package gdpr

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"azugo.io/azugo"
	"github.com/go-quicktest/qt"
	"github.com/valyala/fasthttp"

	"github.com/gmb-lib/go-platform-kit/broker"
	"github.com/gmb-lib/go-platform-kit/propagation"
)

func inRequest(t *testing.T, fn func(ctx *azugo.Context)) {
	t.Helper()

	app := azugo.NewTestApp()
	app.Get("/t", func(ctx *azugo.Context) {
		fn(ctx)
		ctx.StatusCode(fasthttp.StatusNoContent)
	})
	app.Start(t)

	defer app.Stop()

	resp, err := app.TestClient().Get("/t")
	qt.Assert(t, qt.IsNil(err))
	fasthttp.ReleaseResponse(resp)
}

// access is a record about the person id, by which the tests tell records apart.
func access(id string) Access {
	return Access{
		Actor:        broker.Actor{ID: "user-1", Type: "user"},
		DataSubjects: []string{id},
		Operation:    broker.OpRead,
		LawfulBasis:  BasisContract,
		Purpose:      PurposeSigning,
	}
}

// unmarked is an outbox that does not say whether its records outlive the
// process. Enqueue, when gate is set, waits there first.
type unmarked struct {
	Outbox

	entered chan struct{}
	gate    chan struct{}
}

func (o *unmarked) Enqueue(rec *broker.Envelope) error {
	if o.gate != nil {
		o.entered <- struct{}{}

		<-o.gate
	}

	return o.Outbox.Enqueue(rec)
}

// durable is an outbox that says its records outlive the process.
type durable struct{ *unmarked }

func (durable) Durable() bool { return true }

func closeNow(t *testing.T, r *rig) {
	t.Helper()

	qt.Assert(t, qt.IsNil(r.client.Close(context.Background())))
}

// openBreaker makes the client skip the post of a routine record.
func openBreaker(c *Client) {
	c.cfg.BreakerThreshold = 1
	c.openUntil = time.Now().Add(time.Hour)
}

func TestRecordAfterCloseIsPostedAtOnce(t *testing.T) {
	for name, outbox := range map[string]Outbox{
		"memory":   NewMemoryOutbox(8),
		"unmarked": &unmarked{Outbox: NewMemoryOutbox(8)},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, outbox, func(int, *broker.Envelope) error { return nil })
			closeNow(t, r)
			// Not even an open breaker keeps it from the sink.
			openBreaker(r.client)

			inRequest(t, func(ctx *azugo.Context) {
				qt.Check(t, qt.IsNil(r.client.Record(ctx, EventIdentityRead, access("late"))))
			})

			qt.Check(t, qt.HasLen(r.taken, 1))
			qt.Check(t, qt.Equals(outbox.Len(), 0))
			qt.Check(t, qt.HasLen(r.dead, 0))
		})
	}
}

func TestRecordAfterCloseWithoutAPlaceToKeepItSaysSo(t *testing.T) {
	for _, breakerIsOpen := range []bool{false, true} {
		mem, plain := NewMemoryOutbox(8), NewMemoryOutbox(8)

		for name, tc := range map[string]struct {
			outbox Outbox
			held   func() int
		}{
			"memory":   {mem, mem.Len},
			"unmarked": {&unmarked{Outbox: plain}, plain.Len},
		} {
			t.Run(fmt.Sprintf("%s, breaker open %t", name, breakerIsOpen), func(t *testing.T) {
				r := newRig(t, tc.outbox, func(int, *broker.Envelope) error { return errAway })
				closeNow(t, r)

				if breakerIsOpen {
					openBreaker(r.client)
				}

				inRequest(t, func(ctx *azugo.Context) {
					err := r.client.Record(ctx, EventIdentityRead, access("late"))
					qt.Check(t, qt.ErrorIs(err, ErrClosed))
					qt.Check(t, qt.ErrorIs(err, errAway))
				})

				qt.Check(t, qt.HasLen(r.posted, 1))
				qt.Check(t, qt.DeepEquals(r.dead, r.posted))
				qt.Check(t, qt.Equals(tc.held(), 0))
				// Named in a line of its own: nothing will report it later.
				lines := r.errorLines()
				qt.Assert(t, qt.HasLen(lines, 1))
				qt.Check(t, qt.Equals(lines[0].ContextMap()["event_id"], any(r.posted[0])))
			})
		}
	}
}

// A record the sink refuses is set aside as at any other time, also when the
// breaker kept it from being posted first.
func TestRecordAfterCloseThatTheSinkRefusesIsSetAside(t *testing.T) {
	ob := NewMemoryOutbox(8)
	r := newRig(t, ob, func(int, *broker.Envelope) error { return statusError(422) })
	closeNow(t, r)
	openBreaker(r.client)

	inRequest(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.IsNil(r.client.Record(ctx, EventIdentityRead, access("bad"))))
	})

	qt.Check(t, qt.HasLen(r.posted, 1))
	qt.Check(t, qt.DeepEquals(r.dead, r.posted))
	qt.Check(t, qt.Equals(ob.Len(), 0))
}

// A privileged record fails closed after Close as before it: the caller is told,
// and nothing is buffered or dead-lettered, since the access must not happen.
func TestPrivilegedRecordAfterCloseStillFailsClosed(t *testing.T) {
	for name, outbox := range map[string]Outbox{
		"memory": NewMemoryOutbox(8),
		"file":   fileOutbox(t, t.TempDir(), 8),
	} {
		t.Run(name, func(t *testing.T) {
			var away bool

			r := newRig(t, outbox, func(int, *broker.Envelope) error {
				if away {
					return errAway
				}

				return nil
			})
			closeNow(t, r)
			openBreaker(r.client)

			inRequest(t, func(ctx *azugo.Context) {
				qt.Check(t, qt.IsNil(r.client.RecordPrivileged(ctx, EventIdentityRead, access("a"))))

				away = true

				err := r.client.RecordPrivileged(ctx, EventIdentityRead, access("b"))
				qt.Check(t, qt.ErrorIs(err, errAway))
				qt.Check(t, qt.Not(qt.ErrorIs(err, ErrClosed)))
			})

			qt.Check(t, qt.HasLen(r.posted, 2))
			qt.Check(t, qt.HasLen(r.dead, 0))
			qt.Check(t, qt.Equals(outbox.Len(), 0))
		})
	}
}

// A durable outbox takes a record after Close as at any other time.
// The process may end at any moment once Close has begun, so the record goes to
// the disk first, whatever the sink is like, and no post is waited for.
func TestRecordAfterCloseIsKeptByAFileOutbox(t *testing.T) {
	for name, sink := range map[string]error{"sink up": nil, "sink away": errAway} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			posts := 0
			r := newRig(t, fileOutbox(t, dir, 8), func(int, *broker.Envelope) error {
				posts++

				return sink
			})
			closeNow(t, r)

			inRequest(t, func(ctx *azugo.Context) {
				qt.Check(t, qt.IsNil(r.client.Record(ctx, EventIdentityRead, access("late"))))
			})

			qt.Check(t, qt.Equals(posts, 0))
			qt.Check(t, qt.HasLen(r.dead, 0))
			qt.Check(t, qt.Equals(fileOutbox(t, dir, 8).Len(), 1))
		})
	}
}

// An outbox that cannot take the record does not cost it while the sink is up.
func TestRecordAfterCloseWithAFullFileOutboxIsPosted(t *testing.T) {
	ob := fileOutbox(t, t.TempDir(), 1)
	posts := 0
	r := newRig(t, ob, func(int, *broker.Envelope) error {
		posts++

		return nil
	})
	closeNow(t, r)
	enqueue(t, ob, "earlier")

	inRequest(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.IsNil(r.client.Record(ctx, EventIdentityRead, access("late"))))
	})

	qt.Check(t, qt.Equals(posts, 1))
	qt.Check(t, qt.HasLen(r.dead, 0))
}

func TestARecordAFullOutboxCostsAfterCloseIsLoggedAtOnce(t *testing.T) {
	ob := fileOutbox(t, t.TempDir(), 1)
	r := newRig(t, ob, func(int, *broker.Envelope) error { return errAway })
	closeNow(t, r)
	enqueue(t, ob, "earlier")
	r.client.fullReported = time.Now()

	inRequest(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.ErrorIs(r.client.Record(ctx, EventIdentityRead, access("late")), ErrOutboxFull))
	})

	qt.Check(t, qt.HasLen(r.dead, 1))
	qt.Check(t, qt.HasLen(r.logs.FilterMessageSnippet("outbox full").All(), 1))
}

// A record on its way into an outbox that ends with the process, when Close
// begins, is waited for and sent.
func TestCloseWaitsForARecordBeingPutIntoTheOutbox(t *testing.T) {
	ob := &unmarked{Outbox: NewMemoryOutbox(8), entered: make(chan struct{}), gate: make(chan struct{})}
	r := newRig(t, ob, func(n int, _ *broker.Envelope) error {
		if n == 1 {
			return errAway
		}

		return nil
	})

	inRequest(t, func(ctx *azugo.Context) {
		recorded := make(chan error, 1)
		closed := make(chan error, 1)

		go func() { recorded <- r.client.Record(ctx, EventIdentityRead, access("a")) }()

		<-ob.entered

		go func() { closed <- r.client.Close(context.Background()) }()

		select {
		case err := <-closed:
			qt.Check(t, qt.IsNil(err))
			t.Error("Close ended while a record was on its way into the outbox")
			close(ob.gate)
		case <-time.After(100 * time.Millisecond):
			close(ob.gate)
			qt.Check(t, qt.IsNil(<-closed))
		}

		qt.Check(t, qt.IsNil(<-recorded))
	})

	qt.Check(t, qt.HasLen(r.taken, 1))
	qt.Check(t, qt.Equals(ob.Len(), 0))
}

func TestCloseIsNotHeldByADurableOutboxsEnqueue(t *testing.T) {
	ob := durable{&unmarked{Outbox: NewMemoryOutbox(8), entered: make(chan struct{}), gate: make(chan struct{})}}
	r := newRig(t, ob, func(int, *broker.Envelope) error { return errAway })

	inRequest(t, func(ctx *azugo.Context) {
		recorded := make(chan error, 1)
		closed := make(chan error, 1)

		go func() { recorded <- r.client.Record(ctx, EventIdentityRead, access("a")) }()

		<-ob.entered

		go func() { closed <- r.client.Close(context.Background()) }()

		select {
		case err := <-closed:
			qt.Check(t, qt.IsNil(err))
			close(ob.gate)
		case <-time.After(2 * time.Second):
			t.Error("Close waits for an Enqueue of a durable outbox")
			close(ob.gate)
			qt.Check(t, qt.IsNil(<-closed))
		}

		qt.Check(t, qt.IsNil(<-recorded))
	})
}

// Close does not wait for a Record that is waiting for the sink.
func TestCloseDoesNotWaitForARecordThatWaitsForTheSink(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})

	c, err := New(Configuration{}, PosterFunc(func(context.Context, *broker.Envelope) error {
		close(started)
		<-release

		return nil
	}), Options{Outbox: NewMemoryOutbox(1)})
	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsNil(c.Close(context.Background())))
	openBreaker(c)

	inRequest(t, func(ctx *azugo.Context) {
		recorded := make(chan error, 1)
		closed := make(chan error, 1)

		go func() { recorded <- c.Record(ctx, EventIdentityRead, access("slow")) }()

		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Error("the record was not posted")
			close(release)

			return
		}

		go func() { closed <- c.Close(context.Background()) }()

		select {
		case err := <-closed:
			qt.Check(t, qt.IsNil(err))
			close(release)
		case <-time.After(2 * time.Second):
			t.Error("Close waits for a Record that waits for the sink")
			close(release)
			qt.Check(t, qt.IsNil(<-closed))
		}

		qt.Check(t, qt.IsNil(<-recorded))
	})
}

func TestCloseTwiceLeavesAnOutboxOfTheHostsOwnItsRecords(t *testing.T) {
	ob := &unmarked{Outbox: NewMemoryOutbox(8)}
	r := newRig(t, ob, func(int, *broker.Envelope) error { return errAway })
	enqueue(t, ob, "a", "b", "c", "d", "e")

	qt.Check(t, qt.ErrorIs(r.client.Close(context.Background()), errAway))
	qt.Check(t, qt.ErrorIs(r.client.Close(context.Background()), errAway))

	qt.Check(t, qt.Equals(ob.Len(), 5))
	qt.Check(t, qt.HasLen(r.dead, 0))
}

func TestARecordIsNotPutBackIntoAnEmptiedMemoryOutbox(t *testing.T) {
	mem := NewMemoryOutbox(8)
	r := newRig(t, mem, func(int, *broker.Envelope) error { return nil })
	closeNow(t, r)

	qt.Check(t, qt.ErrorIs(r.client.putBack(event("a")), ErrClosed))
	qt.Check(t, qt.Equals(mem.Len(), 0))

	own := &unmarked{Outbox: NewMemoryOutbox(8)}
	r = newRig(t, own, func(int, *broker.Envelope) error { return nil })
	closeNow(t, r)

	qt.Check(t, qt.IsNil(r.client.putBack(event("a"))))
	qt.Check(t, qt.Equals(own.Len(), 1))
}

func quietClient(t *testing.T, outbox Outbox) *Client {
	t.Helper()

	c, err := New(Configuration{}, PosterFunc(func(context.Context, *broker.Envelope) error { return nil }),
		Options{Outbox: outbox})
	qt.Assert(t, qt.IsNil(err))

	return c
}

// Two Close calls at once never both wait for the last record.
func TestTwoCloseCallsAtOnceBothEnd(t *testing.T) {
	for round := range 2000 {
		ob := NewMemoryOutbox(8)
		c := quietClient(t, ob)
		enqueue(t, ob, "a", "b", "c")

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)

		var wg sync.WaitGroup

		for range 2 {
			wg.Go(func() { _ = c.Close(ctx) })
		}

		wg.Wait()

		ended := ctx.Err()

		cancel()
		qt.Assert(t, qt.IsNil(ended), qt.Commentf("round %d: a Close ended only with its context", round))
	}
}

// A Drain that starts beside Close ends by itself, and takes no record Close
// waits for.
func TestADrainStartedBesideCloseEnds(t *testing.T) {
	for round := range 2000 {
		ob := NewMemoryOutbox(8)
		c := quietClient(t, ob)
		enqueue(t, ob, "a")

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		drained := make(chan struct{})

		go func() {
			defer close(drained)

			c.Drain(context.Background())
		}()

		qt.Check(t, qt.IsNil(c.Close(ctx)))

		cancel()

		select {
		case <-drained:
		case <-time.After(time.Second):
			t.Fatalf("round %d: the drainer goes on after Close", round)
		}
	}
}

func waitUntilDraining(c *Client) {
	for {
		c.lcMu.Lock()
		draining := c.draining
		c.lcMu.Unlock()

		if draining {
			return
		}

		time.Sleep(time.Millisecond)
	}
}

// A Flush beside a running drainer does not wait for the record the drainer took.
func TestFlushBesideTheDrainerEnds(t *testing.T) {
	ob := NewMemoryOutbox(8)
	c := quietClient(t, ob)

	ctx, cancel := context.WithCancel(context.Background())
	drained := make(chan struct{})

	go func() {
		defer close(drained)

		c.Drain(ctx)
	}()

	defer func() {
		cancel()
		<-drained
	}()

	waitUntilDraining(c)

	for round := range 2000 {
		enqueue(t, ob, "a")

		limit, stop := context.WithTimeout(context.Background(), time.Second)
		err := c.Flush(limit)
		ended := limit.Err()

		stop()
		qt.Assert(t, qt.IsNil(ended), qt.Commentf("round %d: Flush waited for a record that was gone", round))
		qt.Assert(t, qt.IsNil(err))
	}
}

// The state Flush is in when the drainer has taken the record it saw and now
// waits for the next one. The test above meets it only now and then.
func TestFlushDoesNotWaitBehindADrainerThatHasNothingToHandOut(t *testing.T) {
	c := quietClient(t, NewMemoryOutbox(8))

	ctx, cancel := context.WithCancel(context.Background())
	drained := make(chan struct{})

	go func() {
		defer close(drained)

		c.Drain(ctx)
	}()

	defer func() {
		cancel()
		<-drained
	}()

	for len(c.reading) == 0 {
		time.Sleep(time.Millisecond)
	}

	limit, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()

	_, ok, err := c.take(limit)

	qt.Assert(t, qt.IsNil(err))
	qt.Assert(t, qt.IsFalse(ok))
}

// slowBack takes a record back only after a while.
type slowBack struct {
	*MemoryOutbox
	slow atomic.Bool
}

func (o *slowBack) Enqueue(rec *broker.Envelope) error {
	if o.slow.Load() {
		time.Sleep(250 * time.Millisecond)
	}

	return o.MemoryOutbox.Enqueue(rec)
}

// Close whose time is already up still sees the drainer give its record back.
func TestCloseOutOfTimeLosesNothingTheDrainerHolds(t *testing.T) {
	dir := t.TempDir()
	slow := &slowBack{MemoryOutbox: NewMemoryOutbox(8)}

	for name, outbox := range map[string]Outbox{
		"memory":            NewMemoryOutbox(8),
		"file":              fileOutbox(t, dir, 8),
		"slow to take back": slow,
	} {
		t.Run(name, func(t *testing.T) {
			started := make(chan struct{}, 8)

			var (
				mu   sync.Mutex
				dead int
			)

			c, err := New(Configuration{}, PosterFunc(func(ctx context.Context, _ *broker.Envelope) error {
				started <- struct{}{}

				<-ctx.Done()

				return ctx.Err()
			}), Options{Outbox: outbox, DeadLetter: func(*broker.Envelope) {
				mu.Lock()
				defer mu.Unlock()

				dead++
			}})
			qt.Assert(t, qt.IsNil(err))
			enqueue(t, outbox, "a")
			slow.slow.Store(true)

			go c.Drain(context.Background())

			<-started

			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			qt.Check(t, qt.ErrorIs(c.Close(ctx), context.Canceled))

			mu.Lock()
			defer mu.Unlock()

			switch name {
			case "memory":
				qt.Check(t, qt.Equals(dead, 1))
				qt.Check(t, qt.Equals(outbox.Len(), 0))
			case "file":
				qt.Check(t, qt.Equals(fileOutbox(t, dir, 8).Len(), 1))
			default:
				qt.Check(t, qt.Equals(outbox.Len(), 1))
			}
		})
	}
}

// Records given while Close runs: each is posted, kept on disk, or told to the
// caller or the dead-letter sink, and only one of these.
func TestNoRecordIsLostWithoutAWordWhileCloseRuns(t *testing.T) {
	const records = 60

	for _, kind := range []string{"memory", "file"} {
		t.Run(kind, func(t *testing.T) {
			for round := range 4 {
				dir := t.TempDir()

				var outbox Outbox = NewMemoryOutbox(records)
				if kind == "file" {
					outbox = fileOutbox(t, dir, records)
				}

				var mu sync.Mutex

				posted, dead, told := map[string]int{}, map[string]int{}, map[string]bool{}

				c, err := New(Configuration{RetryBackoff: time.Millisecond}, PosterFunc(func(_ context.Context, rec *broker.Envelope) error {
					if rand.N(3) == 0 {
						return errAway
					}

					mu.Lock()
					defer mu.Unlock()

					posted[rec.DataSubjects[0]]++

					return nil
				}), Options{Outbox: outbox, DeadLetter: func(rec *broker.Envelope) {
					mu.Lock()
					defer mu.Unlock()

					dead[rec.DataSubjects[0]]++
				}})
				qt.Assert(t, qt.IsNil(err))

				drained := make(chan struct{})

				go func() {
					defer close(drained)

					c.Drain(context.Background())
				}()

				waitUntilDraining(c)

				closed := make(chan struct{})

				var wg sync.WaitGroup

				for i := range records {
					switch i {
					case records / 3:
						wg.Go(func() {
							defer close(closed)

							_ = c.Close(context.Background())
						})
					case records * 2 / 3:
						// The last third is given when Close has ended.
						<-closed
					}

					id := fmt.Sprintf("%02d", i)

					// A request of its own for each: a request is not for sharing.
					wg.Go(func() {
						inRequest(t, func(ctx *azugo.Context) {
							if err := c.Record(ctx, EventIdentityRead, access(id)); err != nil {
								mu.Lock()
								defer mu.Unlock()

								told[id] = true
							}
						})
					})
				}

				wg.Wait()

				select {
				case <-drained:
				case <-time.After(5 * time.Second):
					t.Fatal("the drainer did not stop")
				}

				kept := map[string]int{}

				if kind == "file" {
					left := fileOutbox(t, dir, records)
					for left.Len() > 0 {
						rec, err := left.Dequeue(context.Background())
						qt.Assert(t, qt.IsNil(err))

						kept[rec.DataSubjects[0]]++
					}
				} else {
					qt.Check(t, qt.Equals(outbox.Len(), 0))
				}

				var wrong []string

				for i := range records {
					id := fmt.Sprintf("%02d", i)
					if posted[id]+kept[id]+dead[id] != 1 || told[id] && dead[id] != 1 {
						wrong = append(wrong, fmt.Sprintf("%s: posted %d, kept %d, dead %d, told %t",
							id, posted[id], kept[id], dead[id], told[id]))
					}
				}

				qt.Check(t, qt.HasLen(slices.Clip(wrong), 0), qt.Commentf("round %d", round))
			}
		})
	}
}

type contextKey struct{}

// Post is given a context of the library's own, not the request: it has a time
// limit, is not the *azugo.Context, and answers for the request's values, the
// correlation id and whatever the request's context carries (a trace span is
// carried there).
func TestPostIsGivenAPlainContextWithTheRequestsValues(t *testing.T) {
	var seen []string

	c, err := New(Configuration{}, PosterFunc(func(ctx context.Context, _ *broker.Envelope) error {
		_, isRequest := ctx.(*azugo.Context)
		_, limited := ctx.Deadline()
		value, _ := ctx.Value(contextKey{}).(string)

		seen = append(seen, fmt.Sprintf("request=%t limited=%t cancelled=%t correlation=%q value=%q",
			isRequest, limited, ctx.Err() != nil, propagation.CorrelationID(ctx), value))

		return nil
	}))
	qt.Assert(t, qt.IsNil(err))

	inRequest(t, func(ctx *azugo.Context) {
		// What the tracing and the correlation middleware do, in their order.
		installed, cancel := context.WithCancel(context.WithValue(ctx.Context(), contextKey{}, "span"))
		ctx.SetContext(installed)
		ctx.SetUserValue(propagation.RequestValueName(), "corr-1")
		// A request that is given up does not take the post with it.
		cancel()

		qt.Check(t, qt.IsNil(c.Record(ctx, EventIdentityRead, access("a"))))
		qt.Check(t, qt.IsNil(c.RecordPrivileged(ctx, EventIdentityRead, access("b"))))
	})

	// A buffered record is posted by the drainer: nothing of a request is left.
	enqueue(t, c.outbox, "c")
	qt.Assert(t, qt.IsNil(c.Flush(context.Background())))

	want := `request=false limited=true cancelled=false correlation="corr-1" value="span"`
	qt.Check(t, qt.DeepEquals(seen, []string{
		want, want, `request=false limited=true cancelled=false correlation="" value=""`,
	}))
}
