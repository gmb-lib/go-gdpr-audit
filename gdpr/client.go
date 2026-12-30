package gdpr

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"azugo.io/azugo"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/gmb-lib/go-platform-kit/broker"
	"github.com/gmb-lib/go-platform-kit/observability"
)

// Errors returned by the client.
var (
	// ErrNotConfigured is returned when the client has no Poster.
	ErrNotConfigured = errors.New("gdpr-audit: client has no poster")
	// ErrMissingLawfulBasis is returned when an access record carries no lawful
	// basis — GDPR accountability requires one on every access.
	ErrMissingLawfulBasis = errors.New("gdpr-audit: access record missing lawful_basis")
)

// MetricRecordsTotal counts access records by delivery outcome.
const MetricRecordsTotal = "gdpr_audit_records_total"

// Delivery-outcome metric label values.
const (
	outcomePosted       = "posted"        // persisted (sync or drained)
	outcomeBuffered     = "buffered"      // sync post failed or breaker open, queued for retry
	outcomeFailedClosed = "failed_closed" // privileged post failed → caller aborts
	outcomeDropped      = "dropped"       // not persisted and not buffered (dead-lettered when configured)
	outcomeRefused      = "refused"       // the sink refused the record as invalid; set aside, never retried
)

// maxBackoff caps the drainer's exponential backoff.
const maxBackoff = 5 * time.Minute

// flushGiveUp is how many failures in a row tell Flush the sink is away.
const flushGiveUp = 3

// closeGrace is how long Close waits for a stopped drainer once its context has
// ended: for the post in progress to give up and the outbox to have the record
// back, with the disk syncs that takes.
const closeGrace = 500 * time.Millisecond

// flushRecheck is how often Flush, waiting for the drainer to leave the outbox,
// looks whether anything is still in it.
const flushRecheck = 10 * time.Millisecond

// fullReportInterval is the least time between two log lines about records
// dropped because the outbox is full.
const fullReportInterval = time.Minute

// While the sink is away the records waiting for it are reported at most once
// per waitingReportInterval, at error level once the oldest of them is older
// than waitingTooLong.
const (
	waitingReportInterval = 15 * time.Minute
	waitingTooLong        = time.Hour
)

// MaxAttrValueLen is the maximum length (in runes) of a string attribute value.
// Longer values are truncated by sanitize — bounded operational metadata
// (e.g. AttrReason, AttrWhat, AttrRecipient) is permitted, unbounded free text
// is not (see the PII posture in the package documentation).
const MaxAttrValueLen = 256

// DeadLetterFunc receives a record that the client gives up on (the outbox is
// full or cannot take it, the sink refused it as invalid, the client is closed
// with it still in a MemoryOutbox, or it could not be posted once Close had
// begun and the outbox ends with the process) so the service can persist it
// out-of-band (e.g. to local disk or an ops queue) instead of losing it.
// It must not block for long and must not panic.
type DeadLetterFunc func(rec *broker.Envelope)

// Client records GDPR-audit personal-data access. Construct one per service with
// New, run Drain in a background goroutine for buffered-record delivery, and
// call Close on shutdown (it stops the drainer and flushes the outbox in the
// right order). It is safe for concurrent use.
type Client struct {
	cfg        Configuration
	poster     Poster
	outbox     Outbox
	log        *zap.Logger
	deadLetter DeadLetterFunc

	// circuit-breaker state (guards request latency against a slow/failing sink)
	brMu      sync.Mutex
	fails     int
	openUntil time.Time

	// closing: Close has begun.
	closing atomic.Bool

	// For an outbox that ends with the process only: held for reading around a
	// look at closing or emptied and the Enqueue that follows it, and for writing
	// to set them, so that no record goes into the outbox after the last one who
	// would empty it. Never held while the sink is waited for.
	closeMu sync.RWMutex
	emptied bool // Close has emptied a MemoryOutbox

	// reading is held by the one consumer in the outbox, the drainer or a flush,
	// so that two never wait for one record.
	reading chan struct{}

	// drain lifecycle (owned by Drain / Close)
	lcMu      sync.Mutex
	draining  bool
	drainStop context.CancelFunc
	drainDone chan struct{}

	// wait sleeps between two tries of the drainer; false when ctx ended.
	wait func(ctx context.Context, d time.Duration) bool
	// now is the clock the drainer's reports go by.
	now func() time.Time

	// records dropped on a full outbox and not yet named in a log line
	fullMu       sync.Mutex
	fullDropped  int
	fullReported time.Time
}

// Options carries optional dependencies for New.
type Options struct {
	// Outbox overrides the default in-memory fallback buffer. The default
	// MemoryOutbox is per-pod and NON-DURABLE — buffered records are lost on a
	// crash/redeploy. Production services should supply a durable implementation
	// (the shipped FileOutbox, or a DB-backed one).
	Outbox Outbox
	// DeadLetter, when set, receives every record the client gives up on (see
	// DeadLetterFunc) so it can be persisted out-of-band. Strongly recommended
	// together with a MemoryOutbox.
	DeadLetter DeadLetterFunc
	// Logger is used for drop/lifecycle warnings. Defaults to a no-op logger.
	Logger *zap.Logger
}

// New constructs a Client posting through poster. It does not start any
// goroutine; the service runs Drain to deliver buffered records and calls
// Close on shutdown.
func New(cfg Configuration, poster Poster, opts ...Options) (*Client, error) {
	if poster == nil {
		return nil, ErrNotConfigured
	}

	cfg.setDefaults()

	var opt Options
	if len(opts) > 0 {
		opt = opts[0]
	}

	log := opt.Logger
	if log == nil {
		log = zap.NewNop()
	}

	outbox := opt.Outbox
	if outbox == nil {
		outbox = NewMemoryOutbox(cfg.OutboxCapacity)
		log.Warn("gdpr-audit: using the default in-memory outbox — buffered access records will NOT survive a crash/redeploy; supply a durable Outbox (e.g. FileOutbox) or a DeadLetter sink for production")
	}

	return &Client{cfg: cfg, poster: poster, outbox: outbox, log: log, deadLetter: opt.DeadLetter, wait: sleep, now: time.Now, reading: make(chan struct{}, 1)}, nil
}

// Access is the general personal-data-access parameter set. Use it with Record /
// RecordPrivileged for events without a dedicated helper.
type Access struct {
	// Actor is the acting identity, or a service identity for automated access.
	Actor broker.Actor
	// DataSubjects are the people the access concerns — drives subject indexing.
	// Values MUST be pseudonymous internal identity references (e.g. the
	// identity-record ULID) — NEVER national identifiers, personal codes, names,
	// or e-mail addresses.
	DataSubjects []string
	// Resource is what was touched (document/envelope/identity).
	Resource broker.Resource
	// Operation is read | create | update | delete | export.
	Operation broker.Operation
	// LawfulBasis is the GDPR Art. 6 basis (required). See Basis* constants.
	LawfulBasis string
	// Purpose explains why the data was processed. See Purpose* constants.
	Purpose string
	// Channel is interactive | background.
	Channel string
	// Attributes are extra identifiers and bounded operational metadata — never
	// document content or unbounded free text (string values are length-capped
	// at MaxAttrValueLen; content-bearing keys are stripped).
	Attributes map[string]any
}

// Record posts a routine personal-data-access record. On a transient
// access-audit failure (or while the circuit breaker is open) the record is
// buffered to the Outbox for background retry and Record returns nil (graceful
// degradation); it returns an error only when the record is invalid or the
// buffer is full. A record the sink refuses as invalid is set aside and logged
// (see Drain), and Record returns nil for it too.
//
// Once Close has begun, a DurableOutbox (such as FileOutbox) is given the record
// at once, without a post, and the next run sends it. With any other outbox, the
// default among them, the record is posted at once, breaker or not, and when that
// fails Record answers an error that wraps ErrClosed and hands the record to
// DeadLetter.
//
// Back-pressure contract: callers MUST treat a non-nil error from a routine
// Record as non-fatal for the user operation (log + continue) — the
// progression on a sustained sink outage is sync → buffered → buffer-full →
// error, and failing user reads on audit back-pressure inverts the graceful-
// degradation design. Alert on the `dropped` outcome of MetricRecordsTotal
// instead.
func (c *Client) Record(ctx *azugo.Context, eventType string, a Access) error {
	return c.record(ctx, build(eventType, a), false)
}

// RecordPrivileged posts an elevated personal-data-access record fail-closed: if
// it cannot be persisted, RecordPrivileged returns an error so the caller can
// abort the operation. Use it for operator/break-glass access, exports, erasure
// and DSAR fulfilment — accountability is not optional for these. Privileged
// records always attempt the synchronous post, even while the circuit breaker
// is open. Close changes nothing for them: a privileged record is never buffered
// or handed to DeadLetter, before it or after.
func (c *Client) RecordPrivileged(ctx *azugo.Context, eventType string, a Access) error {
	return c.record(ctx, build(eventType, a), true)
}

// record stamps, validates and delivers an access record, applying the
// fail-closed (critical) or buffered (routine) policy on a delivery failure.
func (c *Client) record(ctx *azugo.Context, ev *broker.Envelope, critical bool) error {
	if c == nil || c.poster == nil {
		return ErrNotConfigured
	}

	ev.Categories = []broker.Category{broker.CategoryGDPRAccess}
	ev.Attributes = sanitize(ev.Attributes)

	broker.Stamp(ctx, ev)

	if ev.LawfulBasis == "" {
		return ErrMissingLawfulBasis
	}

	if err := ev.Validate(); err != nil {
		return err
	}

	// Once Close has begun the process may end during a post, so a routine record
	// goes first to an outbox that outlives it. One it cannot take is posted.
	if !critical && c.closing.Load() && c.durable() {
		if err := c.outbox.Enqueue(detach(ev)); err == nil {
			incRecord(outcomeBuffered)

			return nil
		}
	}

	// Breaker open: skip the synchronous attempt to protect interactive
	// latency; buffer immediately. Privileged records always attempt.
	if !critical && c.breakerOpen() {
		return c.bufferOrDeliver(ctx, ev, nil)
	}

	err := c.post(ctx, ev)
	if err == nil {
		incRecord(outcomePosted)

		return nil
	}

	if critical {
		incRecord(outcomeFailedClosed)

		return fmt.Errorf("gdpr-audit: fail-closed access record not persisted: %w", err)
	}

	if status, refused := refusal(err); refused {
		c.refuse(detach(ev), status)

		return nil
	}

	return c.bufferOrDeliver(ctx, ev, err)
}

// errOutboxClosed says that buffer did not use the outbox, see enqueue.
var errOutboxClosed = errors.New("gdpr-audit: the outbox takes nothing more")

// bufferOrDeliver buffers a routine record, or delivers it itself when the
// outbox takes nothing more. cause is why the post failed, nil when the record
// was not posted.
func (c *Client) bufferOrDeliver(ctx context.Context, ev *broker.Envelope, cause error) error {
	err := c.buffer(ev, cause)
	if errors.Is(err, errOutboxClosed) {
		return c.deliverClosing(ctx, detach(ev), cause)
	}

	return err
}

// buffer enqueues a routine record for background delivery; on a full outbox it
// dead-letters the record and returns an error the caller must treat as
// non-fatal (see Record).
func (c *Client) buffer(ev *broker.Envelope, cause error) error {
	// From here the record outlives the request, in the outbox or a dead-letter
	// sink, so it must not share the request's buffer (see detach).
	ev = detach(ev)

	refused, encErr := c.enqueue(ev)
	if refused {
		return errOutboxClosed
	}

	if encErr != nil {
		if errors.Is(encErr, ErrOutboxFull) {
			c.dropFull(ev)
		} else {
			c.drop(ev, "outbox cannot take it", encErr)
		}

		if cause != nil {
			return fmt.Errorf("gdpr-audit: access record not persisted and outbox full: %w", errors.Join(cause, encErr))
		}

		return fmt.Errorf("gdpr-audit: access record not persisted and outbox full: %w", encErr)
	}

	incRecord(outcomeBuffered)
	c.reportFull(false)

	return nil
}

// durable reports whether what the outbox holds outlives the process.
func (c *Client) durable() bool {
	d, ok := c.outbox.(DurableOutbox)

	return ok && d.Durable()
}

// enqueue puts rec into the outbox. An outbox that ends with the process takes
// nothing once Close has begun, since nothing may drain it any more; refused is
// then true.
func (c *Client) enqueue(rec *broker.Envelope) (refused bool, err error) {
	if c.durable() {
		return false, c.outbox.Enqueue(rec)
	}

	c.closeMu.RLock()
	defer c.closeMu.RUnlock()

	if c.closing.Load() {
		return true, nil
	}

	return false, c.outbox.Enqueue(rec)
}

// deliverClosing delivers a routine record that an outbox ending with the
// process no longer takes: posted now unless cause says it just failed, and
// otherwise told to the caller and the dead-letter sink.
func (c *Client) deliverClosing(ctx context.Context, rec *broker.Envelope, cause error) error {
	if cause == nil {
		cause = c.post(ctx, rec)
		if cause == nil {
			incRecord(outcomePosted)

			return nil
		}

		if status, refused := refusal(cause); refused {
			c.refuse(rec, status)

			return nil
		}
	}

	err := errors.Join(ErrClosed, cause)
	c.drop(rec, "the client is closed and the post failed", err)

	return fmt.Errorf("gdpr-audit: access record not persisted: %w", err)
}

// post delivers one record through the Poster, bounded by cfg.Timeout (the
// timeout is enforced here, not advisory), and feeds the circuit breaker.
//
// The parent context is detached via context.WithoutCancel before the timeout
// is derived. Two reasons: (1) deriving a cancel-context directly from a
// pooled fasthttp/azugo request context spawns a stdlib watcher goroutine that
// can outlive the request and read the context after azugo has reset and
// reused it — a data race (caught by -race); (2) an audit post, once started,
// should complete or hit its own timeout rather than be torn down by request
// cancellation — losing the record because the user disconnected is the wrong
// outcome for an accountability log. Context values remain available to the
// Poster; the post is always bounded by cfg.Timeout.
func (c *Client) post(ctx context.Context, rec *broker.Envelope) error {
	return c.postWithin(context.WithoutCancel(ctx), rec)
}

// postWithin is post under a parent whose cancellation ends the attempt. Only a
// context that is no request's may be given: the drainer's, so that stopping it
// does not wait out a sink that hangs.
func (c *Client) postWithin(parent context.Context, rec *broker.Envelope) error {
	pctx, cancel := context.WithTimeout(parent, c.cfg.Timeout)
	defer cancel()

	err := c.poster.Post(pctx, rec)
	c.observe(err)

	return err
}

// postBy is post that also ends at ctx's deadline, so that a sink that hangs
// does not outlast the time a shutdown was given.
func (c *Client) postBy(ctx context.Context, rec *broker.Envelope) error {
	parent := context.WithoutCancel(ctx)

	if deadline, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc

		parent, cancel = context.WithDeadline(parent, deadline)
		defer cancel()
	}

	return c.postWithin(parent, rec)
}

// observe updates the circuit-breaker state from a post outcome.
func (c *Client) observe(err error) {
	if c.cfg.BreakerThreshold <= 0 {
		return
	}

	c.brMu.Lock()
	defer c.brMu.Unlock()

	// A refused record is an answer from a sink that works.
	if _, refused := refusal(err); err == nil || refused {
		c.fails = 0
		c.openUntil = time.Time{}

		return
	}

	c.fails++
	if c.fails >= c.cfg.BreakerThreshold {
		c.openUntil = time.Now().Add(c.cfg.BreakerCooldown)
	}
}

// breakerOpen reports whether the breaker currently short-circuits routine
// synchronous posts. After the cooldown elapses the next call attempts again
// (half-open); a further failure re-opens the breaker.
func (c *Client) breakerOpen() bool {
	if c.cfg.BreakerThreshold <= 0 {
		return false
	}

	c.brMu.Lock()
	defer c.brMu.Unlock()

	return time.Now().Before(c.openUntil)
}

// Drain delivers buffered records until ctx is cancelled. Run it once in a
// background goroutine with an application-lifetime context —
// go client.Drain(appCtx) — never a per-request (pooled) context; prefer
// stopping it via Close, which also flushes. A second concurrent Drain call is
// ignored.
//
// A record is never given up for the number of tries. One that could not be
// posted goes to the back of the outbox, and the drainer waits before its next
// try: from RetryBackoff, doubling up to five minutes, jittered, and back to
// RetryBackoff once the sink answers. While the sink is away that is one try
// per wait, whatever the outbox holds; a record that fails on its own does not
// keep the others from their turn. The records waiting are logged with their
// number and the age of the oldest, at most once every 15 minutes, at error
// level once that age is over an hour.
//
// A buffered record the outbox cannot hand out is waited for in the same way.
//
// A record the sink refuses as invalid (400, 413, 415, 422) can never be
// stored. It is not retried: it is logged once at error level, kept in the
// "refused" folder of a FileOutbox, and handed to the DeadLetter sink when one
// is configured. The client learns the status from an error that has a
// StatusCode() int method, or whose text ends in "returned <status>"; any
// other error is taken as one that may pass.
//
// A Drain called once Close has begun returns at once.
func (c *Client) Drain(ctx context.Context) {
	c.lcMu.Lock()
	// Looked at under lcMu: Close sets closing before it looks for a drainer to
	// stop, so it either stops this one or this one sees it.
	if c.closing.Load() {
		c.lcMu.Unlock()

		return
	}

	if c.draining {
		c.lcMu.Unlock()
		c.log.Warn("gdpr-audit: Drain already running; ignoring duplicate call")

		return
	}

	dctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	c.draining = true
	c.drainStop = cancel
	c.drainDone = done
	c.lcMu.Unlock()

	defer func() {
		cancel()

		c.lcMu.Lock()
		c.draining = false
		c.drainStop = nil
		c.drainDone = nil
		c.lcMu.Unlock()

		close(done)
	}()

	c.drain(dctx)
}

func (c *Client) drain(ctx context.Context) {
	// held are the records the outbox would not take back. They go in again
	// as soon as it takes them.
	var held []*broker.Envelope

	defer func() {
		for _, rec := range held {
			if err := c.putBack(rec); err != nil {
				c.drop(rec, "drain stopped and outbox cannot take it back", err)
			}
		}
	}()

	backoff := c.cfg.RetryBackoff

	// When the oldest record that failed since the sink last answered
	// happened, and when the waiting was last reported.
	var oldest, reported time.Time

	handingOutFails := false

	// An outbox may hand out a record although ctx has ended, so ask first.
	for ctx.Err() == nil {
		var rec *broker.Envelope

		if len(held) > 0 && c.outbox.Len() == 0 {
			rec, held = held[0], held[1:]
		} else {
			var err error

			rec, err = c.dequeue(ctx)

			switch {
			case err == nil:
				handingOutFails = false

				for len(held) > 0 && c.putBack(held[0]) == nil {
					held = held[1:]
				}
			case ctx.Err() != nil:
				return
			case !c.notHandedOut(err, &handingOutFails):
				continue
			case len(held) > 0:
				rec, held = held[0], held[1:]
			default:
				if !c.wait(ctx, backoff) {
					return
				}

				backoff = min(backoff*2, maxBackoff)

				continue
			}
		}

		err := c.postWithin(ctx, rec)
		status, refused := refusal(err)

		switch {
		case err == nil:
			incRecord(outcomePosted)
			c.reportFull(false)
		case refused:
			c.refuse(rec, status)
		default:
			if backErr := c.putBack(rec); backErr != nil {
				if len(held) == 0 && !errors.Is(backErr, ErrOutboxFull) && !errors.Is(backErr, ErrClosed) {
					c.log.Warn("gdpr-audit: the outbox cannot take a record back; it is held in memory", zap.Error(backErr))
				}

				held = append(held, rec)
			}

			if ctx.Err() != nil {
				return
			}

			if !rec.OccurredAt.IsZero() && (oldest.IsZero() || rec.OccurredAt.Before(oldest)) {
				oldest = rec.OccurredAt
			}

			if now := c.now(); now.Sub(reported) >= waitingReportInterval {
				reported = now
				c.reportWaiting(rec, status, c.outbox.Len()+len(held), oldest, now)
			}

			if !c.wait(ctx, backoff) {
				return
			}

			backoff = min(backoff*2, maxBackoff)

			continue
		}

		backoff, oldest = c.cfg.RetryBackoff, time.Time{}
	}
}

// reportWaiting says how many records wait for the sink; at error level once
// the oldest of them is over an hour old.
func (c *Client) reportWaiting(rec *broker.Envelope, status, count int, oldest, now time.Time) {
	var age time.Duration
	if !oldest.IsZero() {
		age = now.Sub(oldest).Truncate(time.Second)
	}

	level := zapcore.WarnLevel
	if age > waitingTooLong {
		level = zapcore.ErrorLevel
	}

	c.log.Log(level, "gdpr-audit: access records are waiting; they are kept and tried again",
		zap.Int("count", count),
		zap.Duration("oldest_age", age),
		zap.String("event_id", rec.EventID),
		zap.Int("status", status),
	)
}

// notHandedOut logs why the outbox handed out no record, and reports whether
// the drainer should wait before it asks again. failing is set while an outbox
// that is not a FileOutbox keeps failing, so that it is logged once.
func (c *Client) notHandedOut(err error, failing *bool) bool {
	var spool *spoolError

	switch {
	case !errors.As(err, &spool):
		if !*failing {
			c.log.Error("gdpr-audit: the outbox cannot hand out a record; it is asked again", zap.Error(err))
		}

		*failing = true
	case spool.setAside:
		incRecord(outcomeRefused)
		c.log.Error("gdpr-audit: a buffered access record cannot be decoded; it was moved to the refused folder",
			zap.String("file", spool.file), zap.Error(spool.err))

		return false
	case spool.first:
		c.log.Error("gdpr-audit: a buffered access record cannot be read; it stays on disk and is tried again",
			zap.String("file", spool.file), zap.Error(spool.err))
	}

	return true
}

// restorer is an outbox that takes back a record it handed out even when newer
// ones have filled it since.
type restorer interface {
	restore(rec *broker.Envelope) error
}

// dequeue is the drainer's Dequeue, as the outbox's one consumer.
func (c *Client) dequeue(ctx context.Context) (*broker.Envelope, error) {
	select {
	case c.reading <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	defer func() { <-c.reading }()

	return c.outbox.Dequeue(ctx)
}

// take is Flush's Dequeue, as the outbox's one consumer. It does not wait for a
// record that another consumer has had: ok is false when the outbox holds none.
func (c *Client) take(ctx context.Context) (rec *broker.Envelope, ok bool, err error) {
	for {
		select {
		case c.reading <- struct{}{}:
			defer func() { <-c.reading }()

			if c.outbox.Len() == 0 {
				return nil, false, nil
			}

			rec, err = c.outbox.Dequeue(ctx)

			return rec, true, err
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-time.After(flushRecheck):
			if c.outbox.Len() == 0 {
				return nil, false, nil
			}
		}
	}
}

// putBack returns a record that is still to be delivered to the outbox. A
// MemoryOutbox that Close has emptied takes nothing back, and putBack answers
// ErrClosed.
func (c *Client) putBack(rec *broker.Envelope) error {
	if _, mem := c.outbox.(*MemoryOutbox); mem {
		c.closeMu.RLock()
		defer c.closeMu.RUnlock()

		if c.emptied {
			return ErrClosed
		}
	}

	if r, ok := c.outbox.(restorer); ok {
		return r.restore(rec)
	}

	return c.outbox.Enqueue(rec)
}

// sleep waits for d, jittered; false when ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(jitter(d))
	defer t.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// returnedStatus reads the status off an error text such as
// "POST https://sink/v1/access-records returned 422". A refusal by a token
// endpoint worded otherwise is about the service's own standing, not about the
// record, and does not match.
var returnedStatus = regexp.MustCompile(`\breturned ([0-9]{3})$`)

// refusal reports the status a failed post carries (0 for none), and whether it
// says the record itself is invalid, so that no later try can store it.
func refusal(err error) (int, bool) {
	if err == nil {
		return 0, false
	}

	var (
		status int
		coded  interface{ StatusCode() int }
	)

	if errors.As(err, &coded) {
		status = coded.StatusCode()
	} else if m := returnedStatus.FindStringSubmatch(err.Error()); m != nil {
		status, _ = strconv.Atoi(m[1])
	}

	switch status {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge,
		http.StatusUnsupportedMediaType, http.StatusUnprocessableEntity:
		return status, true
	}

	return status, false
}

// setAsider is an outbox with a durable place for refused records, apart from
// the queue.
type setAsider interface {
	setAside(rec *broker.Envelope) error
}

// refuse sets aside a record the sink will never store, and says so once.
func (c *Client) refuse(rec *broker.Envelope, status int) {
	incRecord(outcomeRefused)

	var (
		kept    bool
		keepErr error
	)

	if s, ok := c.outbox.(setAsider); ok {
		keepErr = s.setAside(rec)
		kept = keepErr == nil
	}

	c.log.Error("gdpr-audit: access record refused as invalid; it will not be retried",
		zap.String("event_id", rec.EventID),
		zap.Int("status", status),
		zap.Bool("set_aside_on_disk", kept),
		zap.Error(keepErr),
	)

	if c.deadLetter != nil {
		c.deadLetter(rec)
	}
}

// jitter spreads a backoff delay over [d/2, d] so recovering sinks are not hit
// by a thundering herd of synchronized retries.
func jitter(d time.Duration) time.Duration {
	if d <= 1 {
		return d
	}

	half := d / 2

	return half + rand.N(half+1)
}

// Flush synchronously tries every currently-buffered record once, for graceful
// shutdown. A record that is not taken stays in the outbox, and after three
// such failures in a row Flush stops: the sink is away. The error then wraps
// the last failure. Prefer Close, which stops the drainer first so the two do
// not both consume the Outbox.
func (c *Client) Flush(ctx context.Context) error {
	var last error

	handingOutFails := false

	for n, failed := c.outbox.Len(), 0; n > 0 && failed < flushGiveUp && c.outbox.Len() > 0; n-- {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		rec, ok, err := c.take(ctx)
		if !ok {
			if err != nil {
				return err
			}

			break
		}

		if err != nil {
			if ctx.Err() != nil {
				return err
			}

			if c.notHandedOut(err, &handingOutFails) {
				last = err
				failed++
			}

			continue
		}

		err = c.postBy(ctx, rec)
		status, refused := refusal(err)

		switch {
		case err == nil:
			incRecord(outcomePosted)

			failed = 0
		case refused:
			c.refuse(rec, status)

			failed = 0
		default:
			last = err
			failed++

			if backErr := c.putBack(rec); backErr != nil {
				c.drop(rec, "flush failed and outbox cannot take it back", backErr)
			}
		}
	}

	if last != nil {
		return fmt.Errorf("gdpr-audit: flush: access records not delivered: %w", last)
	}

	return nil
}

// Close stops the background drainer (if running), waits for it to exit, and
// then flushes the outbox — the single shutdown call that replaces the manual
// "cancel Drain, then Flush" ordering.
//
// ctx bounds the waiting for the drainer and the sink. Once it has ended, Close
// still waits up to 500 ms for the drainer to put back the record it holds.
// Calls of the outbox and of DeadLetter are not cut short, and with an outbox
// that is not a DurableOutbox Close also waits for the Enqueue calls Record has
// under way.
//
// Record may still be called (see Record): a DurableOutbox goes on taking
// records, and with any other outbox Record posts them itself. Close does not
// wait for those posts.
//
// What the sink did not take stays in the outbox, which keeps it for the next
// run when it is durable. A MemoryOutbox ends with the process, so what it
// still holds is handed to the DeadLetter sink, counted as dropped and logged
// with its number.
func (c *Client) Close(ctx context.Context) error {
	if c.durable() {
		c.closing.Store(true)
	} else {
		// Waits for the records on their way into the outbox, which Flush then
		// sends.
		c.closeMu.Lock()
		c.closing.Store(true)
		c.closeMu.Unlock()
	}

	c.lcMu.Lock()
	stop, done := c.drainStop, c.drainDone
	c.lcMu.Unlock()

	if stop != nil {
		stop()

		select {
		case <-done:
		case <-ctx.Done():
			// The stopped drainer still has to give up its post and put the
			// record back; leaving before that would lose it.
			select {
			case <-done:
			case <-time.After(closeGrace):
			}

			c.abandon()

			return ctx.Err()
		}
	}

	err := c.Flush(ctx)
	c.abandon()

	return err
}

// abandon accounts for the records still buffered as the client closes.
func (c *Client) abandon() {
	c.reportFull(true)

	mem, ok := c.outbox.(*MemoryOutbox)
	if !ok {
		if n := c.outbox.Len(); n > 0 {
			c.log.Warn("gdpr-audit: closed with access records still in the outbox", zap.Int("count", n))
		}

		return
	}

	lost := c.empty(mem)
	for _, rec := range lost {
		incRecord(outcomeDropped)

		if c.deadLetter != nil {
			c.deadLetter(rec)
		}
	}

	if len(lost) > 0 {
		c.log.Error("gdpr-audit: closed with access records in the in-memory outbox; only a dead-letter sink can have kept them",
			zap.Int("count", len(lost)), zap.Bool("dead_letter", c.deadLetter != nil))
	}
}

// empty takes everything out of mem and closes it to records put back. It takes
// them as the outbox's one consumer: a flush under way must not wait for one.
func (c *Client) empty(mem *MemoryOutbox) []*broker.Envelope {
	c.reading <- struct{}{}
	defer func() { <-c.reading }()

	c.closeMu.Lock()
	c.emptied = true
	c.closeMu.Unlock()

	var recs []*broker.Envelope

	for {
		select {
		case rec := <-mem.ch:
			recs = append(recs, rec)
		default:
			return recs
		}
	}
}

// drop counts, logs and (when configured) dead-letters a record that could not
// be persisted or buffered.
func (c *Client) drop(rec *broker.Envelope, reason string, err error) {
	incRecord(outcomeDropped)
	c.log.Error("gdpr-audit: dropping access record",
		zap.String("reason", reason),
		zap.String("event_id", rec.EventID),
		zap.String("event_type", rec.EventType),
		zap.Error(err),
	)

	if c.deadLetter != nil {
		c.deadLetter(rec)
	}
}

// dropFull is drop for a full outbox. An outage fills it and then costs every
// further record, so these are logged by their number, not one by one.
func (c *Client) dropFull(rec *broker.Envelope) {
	incRecord(outcomeDropped)

	c.fullMu.Lock()
	c.fullDropped++
	c.fullMu.Unlock()

	// Once Close has begun there may be no later line: say it now.
	c.reportFull(c.closing.Load())

	if c.deadLetter != nil {
		c.deadLetter(rec)
	}
}

// reportFull logs how many records a full outbox has cost since the last such
// line, at most once per fullReportInterval unless now is set.
func (c *Client) reportFull(now bool) {
	c.fullMu.Lock()
	defer c.fullMu.Unlock()

	if c.fullDropped == 0 || (!now && time.Since(c.fullReported) < fullReportInterval) {
		return
	}

	c.log.Error("gdpr-audit: outbox full; access records dropped", zap.Int("count", c.fullDropped))
	c.fullDropped, c.fullReported = 0, time.Now()
}

// build assembles a GDPR-audit access envelope from the general parameter set.
func build(eventType string, a Access) *broker.Envelope {
	attrs := make(map[string]any, len(a.Attributes)+1)
	for k, v := range a.Attributes {
		attrs[k] = v
	}

	if a.Channel != "" {
		attrs[AttrChannel] = a.Channel
	}

	return &broker.Envelope{
		EventType:    eventType,
		Categories:   []broker.Category{broker.CategoryGDPRAccess},
		Actor:        actor(a.Actor),
		DataSubjects: a.DataSubjects,
		Resource:     resourceOrNil(a.Resource),
		Operation:    a.Operation,
		LawfulBasis:  a.LawfulBasis,
		Purpose:      a.Purpose,
		Outcome:      broker.OutcomeSuccess,
		Attributes:   compact(attrs),
	}
}

func incRecord(outcome string) {
	observability.IncCounter(MetricRecordsTotal, map[string]string{
		observability.LabelOutcome: outcome,
	})
}

// actor returns a pointer to a copy of a when it carries any identity, else nil.
func actor(a broker.Actor) *broker.Actor {
	if a.ID == "" && a.Type == "" && a.Assurance == "" {
		return nil
	}

	return &a
}

// resourceOrNil returns a pointer to r when it carries anything, else nil.
func resourceOrNil(r broker.Resource) *broker.Resource {
	if r.Type == "" && r.ID == "" {
		return nil
	}

	return &r
}

// detach returns a copy of rec that shares no string with it. A handler builds
// a record from values read off the request (a route's id, the correlation id
// from a header), and those point into a buffer the server reuses for the next
// request on the connection; a record kept past its request would come to name
// whatever that next request carried. Attribute values other than strings and
// string slices are kept as given.
func detach(rec *broker.Envelope) *broker.Envelope {
	out := *rec

	out.EventID = strings.Clone(rec.EventID)
	out.CorrelationID = strings.Clone(rec.CorrelationID)
	out.TraceID = strings.Clone(rec.TraceID)
	out.EventType = strings.Clone(rec.EventType)
	out.Operation = broker.Operation(strings.Clone(string(rec.Operation)))
	out.LawfulBasis = strings.Clone(rec.LawfulBasis)
	out.Purpose = strings.Clone(rec.Purpose)
	out.Outcome = broker.Outcome(strings.Clone(string(rec.Outcome)))
	out.IP = strings.Clone(rec.IP)
	out.Device = strings.Clone(rec.Device)
	out.PrevHash = strings.Clone(rec.PrevHash)
	out.Hash = strings.Clone(rec.Hash)

	if rec.Categories != nil {
		out.Categories = make([]broker.Category, len(rec.Categories))
		for i, cat := range rec.Categories {
			out.Categories[i] = broker.Category(strings.Clone(string(cat)))
		}
	}

	if rec.Actor != nil {
		out.Actor = &broker.Actor{
			ID:        strings.Clone(rec.Actor.ID),
			Type:      strings.Clone(rec.Actor.Type),
			Assurance: strings.Clone(rec.Actor.Assurance),
		}
	}

	out.DataSubjects = cloneStrings(rec.DataSubjects)

	if rec.Resource != nil {
		out.Resource = &broker.Resource{
			Type: strings.Clone(rec.Resource.Type),
			ID:   strings.Clone(rec.Resource.ID),
		}
	}

	if rec.Attributes != nil {
		out.Attributes = make(map[string]any, len(rec.Attributes))
		for k, v := range rec.Attributes {
			switch val := v.(type) {
			case string:
				v = strings.Clone(val)
			case []string:
				v = cloneStrings(val)
			}

			out.Attributes[strings.Clone(k)] = v
		}
	}

	return &out
}

func cloneStrings(ss []string) []string {
	if ss == nil {
		return nil
	}

	out := make([]string, len(ss))
	for i, s := range ss {
		out[i] = strings.Clone(s)
	}

	return out
}

func subjects(id string) []string {
	if id == "" {
		return nil
	}

	return []string{id}
}

func channelOr(channel, def string) string {
	if channel == "" {
		return def
	}

	return channel
}

func opOr(op, def broker.Operation) broker.Operation {
	if op == "" {
		return def
	}

	return op
}

// forbiddenAttrKeys name attribute payloads that would put document content or
// unbounded free text into the access log. This log is itself PII — only
// identifiers, the operation, the basis, and bounded operational metadata
// belong in it.
var forbiddenAttrKeys = []string{
	"document_bytes", "content_bytes", "file_bytes", "content",
	"free_text", "note", "comment", "body", "payload", "message",
	"description", "remarks",
}

// sanitize drops content-bearing attribute keys defensively and truncates any
// string attribute value to MaxAttrValueLen runes, so permitted operational
// metadata (reason/what/recipient) stays bounded. The publisher additionally
// strips bearer-token-shaped keys (broker.Stamp).
func sanitize(attrs map[string]any) map[string]any {
	if len(attrs) == 0 {
		return attrs
	}

	for k := range attrs {
		lk := strings.ToLower(k)
		for _, f := range forbiddenAttrKeys {
			if strings.Contains(lk, f) {
				delete(attrs, k)

				break
			}
		}
	}

	for k, v := range attrs {
		s, ok := v.(string)
		if !ok {
			continue
		}

		if r := []rune(s); len(r) > MaxAttrValueLen {
			attrs[k] = string(r[:MaxAttrValueLen])
		}
	}

	return attrs
}

// compact removes nil and empty-string attribute values; booleans and numbers
// (incl. zero) are kept.
func compact(attrs map[string]any) map[string]any {
	for k, v := range attrs {
		if v == nil {
			delete(attrs, k)

			continue
		}

		if s, ok := v.(string); ok && s == "" {
			delete(attrs, k)
		}
	}

	if len(attrs) == 0 {
		return nil
	}

	return attrs
}
