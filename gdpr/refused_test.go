package gdpr_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"azugo.io/azugo"
	"github.com/go-quicktest/qt"

	"github.com/gmb-lib/go-gdpr-audit/gdpr"
	"github.com/gmb-lib/go-platform-kit/broker"
)

// A record refused on the request's own post is not queued to be refused again,
// does not fail the caller's read and does not open the breaker.
func TestRecordTheSinkRefusesIsNotBuffered(t *testing.T) {
	cfg := testConfig()
	cfg.BreakerThreshold = 1
	cfg.BreakerCooldown = time.Minute

	var (
		posts int
		dead  []*broker.Envelope
	)

	ob := gdpr.NewMemoryOutbox(16)
	client, err := gdpr.New(cfg, gdpr.PosterFunc(func(context.Context, *broker.Envelope) error {
		posts++

		return errors.New("auth-client: POST http://sink/v1/access-records returned 422")
	}), gdpr.Options{
		Outbox:     ob,
		DeadLetter: func(rec *broker.Envelope) { dead = append(dead, rec) },
	})
	qt.Assert(t, qt.IsNil(err))

	withCtx(t, func(ctx *azugo.Context) {
		qt.Check(t, qt.IsNil(client.Record(ctx, gdpr.EventDocumentAccess, routineAccess())))
		qt.Check(t, qt.IsNil(client.Record(ctx, gdpr.EventDocumentAccess, routineAccess())))
		// A privileged record stays fail-closed: the caller aborts, so there is
		// nothing to set aside.
		qt.Check(t, qt.IsNotNil(client.RecordPrivileged(ctx, gdpr.EventPrivilegedAccess, routineAccess())))
	})

	qt.Check(t, qt.Equals(posts, 3))
	qt.Check(t, qt.Equals(ob.Len(), 0))
	qt.Check(t, qt.HasLen(dead, 2))
}
