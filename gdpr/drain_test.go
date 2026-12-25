package gdpr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-quicktest/qt"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/gmb-lib/go-platform-kit/broker"
)

var errAway = errors.New("dial tcp: connection refused")

// rig is a client whose drainer does not sleep: the waits it asks for are
// kept instead. Its poster is script, called with the number of the post.
type rig struct {
	client *Client
	logs   *observer.ObservedLogs
	posted []string // event id of every post, in order
	taken  []string // event ids the sink accepted
	waits  []time.Duration
	dead   []string
}

func newRig(t *testing.T, outbox Outbox, script func(n int, rec *broker.Envelope) error) *rig {
	t.Helper()

	core, logs := observer.New(zapcore.DebugLevel)
	r := &rig{logs: logs}

	client, err := New(Configuration{MaxRetries: 1}, PosterFunc(func(_ context.Context, rec *broker.Envelope) error {
		r.posted = append(r.posted, rec.EventID)

		err := script(len(r.posted), rec)
		if err == nil {
			r.taken = append(r.taken, rec.EventID)
		}

		return err
	}), Options{
		Outbox:     outbox,
		Logger:     zap.New(core),
		DeadLetter: func(rec *broker.Envelope) { r.dead = append(r.dead, rec.EventID) },
	})
	qt.Assert(t, qt.IsNil(err))

	client.wait = func(ctx context.Context, d time.Duration) bool {
		r.waits = append(r.waits, d)

		return ctx.Err() == nil
	}
	r.client = client

	return r
}

func (r *rig) errorLines() []observer.LoggedEntry {
	return r.logs.FilterLevelExact(zapcore.ErrorLevel).All()
}

func event(id string) *broker.Envelope {
	return &broker.Envelope{EventID: id, DataSubjects: []string{"subject-of-" + id}}
}

func enqueue(t *testing.T, outbox Outbox, ids ...string) {
	t.Helper()

	for _, id := range ids {
		qt.Assert(t, qt.IsNil(outbox.Enqueue(event(id))))
	}
}

func fileOutbox(t *testing.T, dir string, capacity int) *FileOutbox {
	t.Helper()

	o, err := NewFileOutbox(dir, capacity)
	qt.Assert(t, qt.IsNil(err))

	return o
}

// run drains until the script cancels, with a limit for a script that never does.
func run(t *testing.T, r *rig, script func(cancel context.CancelFunc)) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	script(cancel)
	r.client.Drain(ctx)
	qt.Check(t, qt.Not(qt.ErrorIs(ctx.Err(), context.DeadlineExceeded)))
}

func TestDrainNeverGivesARecordUp(t *testing.T) {
	const failures = 40

	var stop context.CancelFunc

	ob := NewMemoryOutbox(4)
	r := newRig(t, ob, func(n int, _ *broker.Envelope) error {
		if n <= failures {
			return errAway
		}

		stop()

		return nil
	})
	enqueue(t, ob, "a")
	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	qt.Check(t, qt.DeepEquals(r.taken, []string{"a"}))
	qt.Check(t, qt.HasLen(r.dead, 0))
	qt.Assert(t, qt.HasLen(r.waits, failures))

	want := time.Second
	for i, got := range r.waits {
		qt.Check(t, qt.Equals(got, want), qt.Commentf("wait %d", i))
		want = min(2*want, 5*time.Minute)
	}

	qt.Check(t, qt.Equals(r.waits[failures-1], 5*time.Minute))
}

func TestDrainStartsTheWaitOverOnceTheSinkAnswers(t *testing.T) {
	var stop context.CancelFunc

	ob := NewMemoryOutbox(4)
	r := newRig(t, ob, func(n int, _ *broker.Envelope) error {
		switch n {
		case 1, 2, 4:
			return errAway
		case 5:
			stop()
		}

		return nil
	})
	enqueue(t, ob, "a", "b")
	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	qt.Check(t, qt.DeepEquals(r.waits, []time.Duration{time.Second, 2 * time.Second, time.Second}))
}

func TestDrainTriesOneRecordPerWaitAndTheyTakeTurns(t *testing.T) {
	var stop context.CancelFunc

	ob := NewMemoryOutbox(8)
	r := newRig(t, ob, func(n int, rec *broker.Envelope) error {
		// The sink is away for four posts; after that only "a" keeps failing.
		if n <= 4 || rec.EventID == "a" && n < 8 {
			return errAway
		}

		if rec.EventID == "a" {
			stop()
		}

		return nil
	})
	enqueue(t, ob, "a", "b", "c")
	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	// b and c are delivered while a still fails.
	qt.Check(t, qt.DeepEquals(r.posted, []string{"a", "b", "c", "a", "b", "c", "a", "a"}))
	qt.Check(t, qt.DeepEquals(r.taken, []string{"b", "c", "a"}))
	// One wait for every failed post, so never two tries without one.
	qt.Check(t, qt.HasLen(r.waits, 5))
}

func TestRefusal(t *testing.T) {
	text := func(format string, args ...any) error { return fmt.Errorf(format, args...) }

	for _, tc := range []struct {
		err     error
		refused bool
	}{
		{text("access-audit: POST http://sink/v1/access-records returned %d", 400), true},
		{text("auth-client: POST http://sink/v1/access-records returned %d", 413), true},
		{text("access audit: POST http://sink/v1/access-records returned %d", 415), true},
		{text("post: %w", text("returned %d", 422)), true},
		{fmt.Errorf("post: %w", statusError(422)), true},
		{text("returned %d", 401), false},
		{text("returned %d", 403), false},
		{text("returned %d", 404), false},
		{text("returned %d", 408), false},
		{text("returned %d", 409), false},
		{text("returned %d", 425), false},
		{text("returned %d", 429), false},
		{text("returned %d", 500), false},
		{text("returned %d", 503), false},
		{statusError(503), false},
		{text("auth-client: the token call responded %d", 400), false},
		{text("returned 422 bytes, then the connection was lost"), false},
		{context.DeadlineExceeded, false},
		{errAway, false},
	} {
		_, refused := refusal(tc.err)
		qt.Check(t, qt.Equals(refused, tc.refused), qt.Commentf("%v", tc.err))
	}
}

type statusError int

func (e statusError) Error() string   { return "refused" }
func (e statusError) StatusCode() int { return int(e) }

func TestDrainSetsARefusedRecordAside(t *testing.T) {
	var stop context.CancelFunc

	dir := t.TempDir()
	ob := fileOutbox(t, dir, 8)
	r := newRig(t, ob, func(_ int, rec *broker.Envelope) error {
		if rec.EventID == "bad" {
			return errors.New("POST http://sink returned 422")
		}

		stop()

		return nil
	})
	enqueue(t, ob, "bad", "good")
	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	qt.Check(t, qt.DeepEquals(r.posted, []string{"bad", "good"}))
	qt.Check(t, qt.HasLen(r.waits, 0))
	qt.Check(t, qt.DeepEquals(r.dead, []string{"bad"}))

	files, err := filepath.Glob(filepath.Join(dir, "refused", "*.json"))
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.HasLen(files, 1))

	data, err := os.ReadFile(files[0])
	qt.Assert(t, qt.IsNil(err))

	var kept broker.Envelope
	qt.Assert(t, qt.IsNil(json.Unmarshal(data, &kept)))
	qt.Check(t, qt.Equals(kept.EventID, "bad"))

	// The next run does not take it back into the queue.
	qt.Check(t, qt.Equals(fileOutbox(t, dir, 8).Len(), 0))

	lines := r.errorLines()
	qt.Assert(t, qt.HasLen(lines, 1))

	fields := lines[0].ContextMap()
	qt.Check(t, qt.Equals(fields["event_id"], any("bad")))
	qt.Check(t, qt.Equals(fields["status"], any(int64(422))))
	qt.Check(t, qt.IsFalse(strings.Contains(fmt.Sprint(lines[0].Message, fields), "subject-of-")))
}

// The drainer takes a record out, a new one fills the outbox while it is being
// posted, and the post fails: the first one must not be lost for that.
func TestDrainKeepsTheRecordAFullOutboxCannotTakeBack(t *testing.T) {
	for name, outbox := range map[string]Outbox{
		"memory": NewMemoryOutbox(1),
		"file":   fileOutbox(t, t.TempDir(), 1),
	} {
		t.Run(name, func(t *testing.T) {
			var stop context.CancelFunc

			r := newRig(t, outbox, func(n int, _ *broker.Envelope) error {
				switch n {
				case 1:
					qt.Check(t, qt.IsNil(outbox.Enqueue(event("new"))))

					return errAway
				case 3:
					stop()
				}

				return nil
			})
			enqueue(t, outbox, "old")
			run(t, r, func(cancel context.CancelFunc) { stop = cancel })

			slices.Sort(r.taken)
			qt.Check(t, qt.DeepEquals(r.taken, []string{"new", "old"}), qt.Commentf("posted %v", r.posted))
			qt.Check(t, qt.HasLen(r.dead, 0))
			qt.Check(t, qt.HasLen(r.errorLines(), 0))
		})
	}
}

func TestFullOutboxIsLoggedByNumber(t *testing.T) {
	ob := fileOutbox(t, t.TempDir(), 1)
	r := newRig(t, ob, func(int, *broker.Envelope) error { return errAway })

	qt.Assert(t, qt.IsNil(r.client.buffer(event("kept"), nil)))

	for i := range 4 {
		qt.Check(t, qt.ErrorIs(r.client.buffer(event(fmt.Sprint(i)), nil), ErrOutboxFull))
	}

	qt.Check(t, qt.HasLen(r.errorLines(), 1))
	qt.Check(t, qt.IsNotNil(r.client.Close(context.Background())))

	var counts []any

	for _, line := range r.errorLines() {
		qt.Check(t, qt.Equals(line.Message, "gdpr-audit: outbox full; access records dropped"))
		counts = append(counts, line.ContextMap()["count"])
	}

	qt.Check(t, qt.DeepEquals(counts, []any{int64(1), int64(3)}))
	qt.Check(t, qt.HasLen(r.dead, 4))
}

func TestCloseLeavesADurableOutboxItsRecords(t *testing.T) {
	dir := t.TempDir()
	ob := fileOutbox(t, dir, 8)
	r := newRig(t, ob, func(int, *broker.Envelope) error { return errAway })
	enqueue(t, ob, "a", "b", "c", "d", "e")

	qt.Check(t, qt.ErrorIs(r.client.Close(context.Background()), errAway))
	// Three in a row say the sink is away; the others are not tried.
	qt.Check(t, qt.HasLen(r.posted, 3))
	qt.Check(t, qt.HasLen(r.dead, 0))
	qt.Check(t, qt.Equals(fileOutbox(t, dir, 8).Len(), 5))
}

func TestCloseHandsOverWhatAMemoryOutboxHolds(t *testing.T) {
	ob := NewMemoryOutbox(8)
	r := newRig(t, ob, func(int, *broker.Envelope) error { return errAway })
	enqueue(t, ob, "a", "b", "c", "d", "e")

	qt.Check(t, qt.ErrorIs(r.client.Close(context.Background()), errAway))
	slices.Sort(r.dead)
	qt.Check(t, qt.DeepEquals(r.dead, []string{"a", "b", "c", "d", "e"}))

	lines := r.errorLines()
	qt.Assert(t, qt.HasLen(lines, 1))
	qt.Check(t, qt.Equals(lines[0].ContextMap()["count"], any(int64(5))))
}

func TestCloseEndsAHungPostAndKeepsTheRecord(t *testing.T) {
	dir := t.TempDir()
	ob := fileOutbox(t, dir, 8)
	enqueue(t, ob, "a")

	started := make(chan struct{}, 8)

	client, err := New(Configuration{Timeout: time.Minute}, PosterFunc(func(ctx context.Context, _ *broker.Envelope) error {
		started <- struct{}{}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Second):
			return errAway
		}
	}), Options{Outbox: ob})
	qt.Assert(t, qt.IsNil(err))

	go client.Drain(context.Background())

	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	begun := time.Now()
	qt.Check(t, qt.IsNotNil(client.Close(ctx)))
	qt.Check(t, qt.IsTrue(time.Since(begun) < 3*time.Second), qt.Commentf("Close took %v", time.Since(begun)))
	qt.Check(t, qt.Equals(fileOutbox(t, dir, 8).Len(), 1))
}

// A durable outbox has the record on disk again while the drainer waits, even
// when a new one has filled it in the meantime.
func TestDrainPutsARecordBackOnDiskPastTheCapacity(t *testing.T) {
	dir := t.TempDir()
	ob := fileOutbox(t, dir, 1)
	r := newRig(t, ob, func(int, *broker.Envelope) error {
		qt.Check(t, qt.IsNil(ob.Enqueue(event("new"))))

		return errAway
	})
	enqueue(t, ob, "old")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	onDisk := 0
	r.client.wait = func(context.Context, time.Duration) bool {
		onDisk = fileOutbox(t, dir, 1).Len()

		return false
	}
	r.client.Drain(ctx)

	qt.Check(t, qt.Equals(onDisk, 2))
}

// A file that cannot be read (here a directory in its place, as good as a
// permission or no file descriptor left) stays, is logged once and is
// delivered when it can be read again.
func TestDrainKeepsAFileItCannotRead(t *testing.T) {
	var stop context.CancelFunc

	dir := t.TempDir()
	ob := fileOutbox(t, dir, 8)
	enqueue(t, ob, "a", "b")

	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.HasLen(files, 2))

	kept := map[string][]byte{}

	for _, f := range files {
		data, err := os.ReadFile(f)
		qt.Assert(t, qt.IsNil(err))

		kept[f] = data

		qt.Assert(t, qt.IsNil(os.Remove(f)))
		qt.Assert(t, qt.IsNil(os.Mkdir(f, 0o700)))
	}

	r := newRig(t, ob, func(n int, _ *broker.Envelope) error {
		if n == 2 {
			stop()
		}

		return nil
	})

	waits := 0
	r.client.wait = func(ctx context.Context, _ time.Duration) bool {
		waits++
		if waits == 5 {
			qt.Check(t, qt.Equals(ob.Len(), 2))

			for f, data := range kept {
				qt.Check(t, qt.IsNil(os.Remove(f)))
				qt.Check(t, qt.IsNil(os.WriteFile(f, data, 0o600)))
			}
		}

		return ctx.Err() == nil && waits < 20
	}

	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	slices.Sort(r.taken)
	qt.Check(t, qt.DeepEquals(r.taken, []string{"a", "b"}))
	qt.Check(t, qt.Equals(waits, 5))
	qt.Check(t, qt.HasLen(r.errorLines(), 1))
}

func TestDrainMovesAFileItCannotDecode(t *testing.T) {
	var stop context.CancelFunc

	dir := t.TempDir()
	qt.Assert(t, qt.IsNil(os.WriteFile(filepath.Join(dir, "00000000000000000001-000001.json"), []byte("{not json"), 0o600)))

	ob := fileOutbox(t, dir, 8)
	enqueue(t, ob, "good")

	r := newRig(t, ob, func(int, *broker.Envelope) error {
		stop()

		return nil
	})
	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	qt.Check(t, qt.DeepEquals(r.taken, []string{"good"}))
	qt.Check(t, qt.HasLen(r.waits, 0))
	qt.Check(t, qt.HasLen(r.errorLines(), 1))

	data, err := os.ReadFile(filepath.Join(dir, "refused", "00000000000000000001-000001.json"))
	qt.Assert(t, qt.IsNil(err))
	qt.Check(t, qt.Equals(string(data), "{not json"))
}

// noReturn is an outbox that cannot take a record back once it has been handed
// out, as a disk with no room cannot.
type noReturn struct {
	*MemoryOutbox
	broken bool
}

func (o *noReturn) Enqueue(rec *broker.Envelope) error {
	if o.broken {
		return errors.New("no space left on device")
	}

	return o.MemoryOutbox.Enqueue(rec)
}

func TestDrainHoldsEveryRecordTheOutboxCannotTakeBack(t *testing.T) {
	var stop context.CancelFunc

	ob := &noReturn{MemoryOutbox: NewMemoryOutbox(8)}
	enqueue(t, ob, "a", "b", "c")
	ob.broken = true

	r := newRig(t, ob, func(n int, _ *broker.Envelope) error {
		if n <= 3 {
			return errAway
		}

		if n == 6 {
			stop()
		}

		return nil
	})
	run(t, r, func(cancel context.CancelFunc) { stop = cancel })

	slices.Sort(r.taken)
	qt.Check(t, qt.DeepEquals(r.taken, []string{"a", "b", "c"}))
	qt.Check(t, qt.HasLen(r.dead, 0))
}

func TestDrainSaysAgainHowManyWait(t *testing.T) {
	start := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	now := start

	ob := NewMemoryOutbox(8)
	r := newRig(t, ob, func(int, *broker.Envelope) error { return errAway })

	for _, id := range []string{"a", "b", "c"} {
		rec := event(id)
		rec.OccurredAt = start
		qt.Assert(t, qt.IsNil(ob.Enqueue(rec)))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	r.client.now = func() time.Time { return now }
	r.client.wait = func(_ context.Context, d time.Duration) bool {
		now = now.Add(d)

		return now.Sub(start) < 2*time.Hour
	}
	r.client.Drain(ctx)

	var (
		ages   []time.Duration
		levels []zapcore.Level
	)

	for _, line := range r.logs.FilterMessageSnippet("are waiting").All() {
		fields := line.ContextMap()
		qt.Check(t, qt.Equals(fields["count"], any(int64(3))))

		age, _ := fields["oldest_age"].(time.Duration)
		ages = append(ages, age)
		levels = append(levels, line.Level)
	}

	qt.Assert(t, qt.IsTrue(len(ages) >= 6 && len(ages) <= 9), qt.Commentf("lines at ages %v", ages))
	qt.Check(t, qt.Equals(ages[0], time.Duration(0)))

	for i, age := range ages {
		if i > 0 {
			qt.Check(t, qt.IsTrue(age-ages[i-1] >= 15*time.Minute), qt.Commentf("lines at ages %v", ages))
			qt.Check(t, qt.IsTrue(age-ages[i-1] <= 20*time.Minute), qt.Commentf("lines at ages %v", ages))
		}

		want := zapcore.WarnLevel
		if age > time.Hour {
			want = zapcore.ErrorLevel
		}

		qt.Check(t, qt.Equals(levels[i], want), qt.Commentf("line at age %v", age))
	}
}
