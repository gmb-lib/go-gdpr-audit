package gdpr

import (
	"context"

	"github.com/gmb-lib/go-platform-kit/broker"
)

// Poster synchronously delivers one access record to the access-audit service,
// authenticated as the calling service. It is implemented by the consuming
// service — typically over go-authbyte's DPoP-bound PostJSON — so this library
// stays free of a hard transport/auth dependency and is easy to test.
//
// Post is called from request goroutines and from the background drainer, and is
// always given a plain context.Context, never the request's *azugo.Context, so a
// type assertion for that never succeeds. Use a call that takes a
// context.Context, such as go-authbyte's DoService.
//
// The context carries the client's time limit, and Post must end its call when
// the context ends. For a record posted in a request it also carries the
// request's values (correlation id, trace span), readable until the record call
// returns, but not the request's cancellation. A record posted out of the outbox
// comes with no request's values; its correlation id is in rec.CorrelationID.
// Do not keep the context after Post returns.
//
// A non-nil error means the record was NOT persisted; the client then buffers
// (routine) or fails closed (privileged) accordingly.
type Poster interface {
	Post(ctx context.Context, rec *broker.Envelope) error
}

// PosterFunc adapts a function to the Poster interface.
type PosterFunc func(ctx context.Context, rec *broker.Envelope) error

// Post calls f.
func (f PosterFunc) Post(ctx context.Context, rec *broker.Envelope) error {
	return f(ctx, rec)
}
