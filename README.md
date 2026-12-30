# go-gdpr-audit

The **GDPR-audit** (GDPR personal-data access) audit client for eIDAS signing services. Every
service that touches personal data imports it to record **who accessed whose data, when,
why, and on what lawful basis** — the log that demonstrates GDPR accountability
(Art. 5(2)), answers DSARs (Art. 15), and feeds personal-data-breach detection
(Art. 33/34). It is the client half of the reusable **`access-audit`** service.

**Scope:** this library targets [Azugo](https://azugo.io) services — its helper entrypoints
take `*azugo.Context` by design (the transport-level `Poster` is stack-agnostic).
`DataSubjects` values must be **pseudonymous internal identity references**, never national
identifiers, names, or e-mail addresses.

Unlike the signing-evidence (eIDAS-audit) and security (NIS2-audit) streams, GDPR access records
must be **durably committed and queryable by subject**, so this is a **synchronous client —
not the broker**. Each record is the frozen `broker.Envelope` tagged `gdpr_access` and
POSTed synchronously to the `access-audit` service (its own per-system DB) through an
injected **`Poster`**, with a local **outbox + retry** for graceful degradation.

## Delivery policy

| Path | Helpers | On a delivery failure |
|---|---|---|
| **Routine** reads | `Record`, `DocumentAccessed`, `IdentityRead`, `DSARReceived`, … | **buffered** to the outbox and retried until it is stored; the call returns `nil` (degrades gracefully) |
| **Privileged** / elevated | `RecordPrivileged`, `OperatorAccess`, `Export`, `ErasurePurge`, `DSARFulfilled`, `IdentityDeleted` | **fail-closed**: the call returns an error so the operation can abort |

Every post is bounded by the configured **timeout (enforced per post)**, and a **circuit
breaker** buffers routine records immediately while the sink is slow/failing (privileged posts
always attempt). Records the client gives up on are handed to the optional **`DeadLetter`**
sink. The client copies a record before it buffers or dead-letters it, so an
`Outbox` or a `DeadLetter` sink may keep the record as given: no value in it still points
into the request's buffer, which the server reuses for the next request.

## Retries, refusals and a full buffer

**A buffered record is never given up for the number of tries.** The drainer waits between
tries: from `ACCESS_AUDIT_RETRY_BACKOFF` (`1s`), doubling up to 5 minutes, jittered over
[d/2, d], and back to the start once the sink answers. A record that is not taken goes to the
back of the queue, so while the sink is away there is **one try per wait** however many records
are buffered, and a record that fails on its own does not keep the others from their turn.
No answer, a time-out, `401`, `403`, `404`, `408`, `409`, `425`, `429`, any `5xx` and any
error without a status are all retried.

**A record the sink refuses as invalid** (`400`, `413`, `415`, `422`) can never be stored. It is
not retried: it is logged once at error level with its `event_id` and the status, counted as
`refused`, handed to `DeadLetter`, and with a `FileOutbox` kept as a JSON file in the
`refused/` folder of the spool directory. The client never reads or removes those files, and
they do not count against the capacity: look at them and clear them yourself. They hold
personal-data references, like the queue.

The client learns the status from the `Poster`'s error: one with a `StatusCode() int` method,
or one whose text ends in `returned <status>`, such as
`fmt.Errorf("access-audit: POST %s returned %d", url, resp.StatusCode)`. Any other error is
taken as one that may pass, so a `Poster` that words a refusal differently has it retried for
ever.

**The buffer is bounded** (`ACCESS_AUDIT_OUTBOX_CAPACITY`, or the capacity given to
`NewFileOutbox`; 1024 by default). When it is full the **new** record is refused: `Record`
returns an error, the record goes to `DeadLetter`, and error lines say how many were dropped
(at most one a minute, and one at `Close` for the rest).

**Set the capacity for the outage you want to ride out:** at least the most records your service
writes in a second, times the seconds the sink may be away. One record a second for four hours is
14400; the default of 1024 is then full after 17 minutes. `ACCESS_AUDIT_OUTBOX_CAPACITY` sizes the
default in-memory buffer only; a `FileOutbox` takes the number you pass to `NewFileOutbox`, so pass
`cfg.OutboxCapacity` there if the setting is to apply. A `FileOutbox` keeps one file for each
record: allow one filesystem block (typically 4 KiB) and one inode for each.

While records wait for the sink, a line says how many and how old the oldest is, at most once every
15 minutes: a warning, and an error once the oldest is over an hour old.

## Files the outbox cannot hand out

A spool file is removed only after it was read and decoded.

- One that **cannot be read** (no file descriptor left, a permission, a failing disk) stays where it
  is. It is logged when the trouble starts, and the drainer waits and tries again as it does for a
  sink that is away.
- One that **cannot be decoded** is moved to `refused/` and logged once.

## Sending a refused record again

Remove the cause first (the log line has the status; the file is the record as it was posted). Then
move the file from `refused/` back into the spool directory, keeping its name, and restart the
service: the directory is listed only at start. The sink takes a repeated `event_id` once, so a
record sent twice does no harm.

`refused/` is on the same volume as the queue and nothing limits it. If it fills the volume, new
records cannot be buffered. Watch its size and clear what you have dealt with.

## Stopping the service

`Close` stops the drainer, cutting short a post in progress, and tries what is buffered once
more within its context, giving up after three failures in a row. When the context ends while
the drainer still holds a record, `Close` waits up to half a second more for it to be put back.
A `Drain` called once `Close` has begun returns at once.

**A record given once `Close` has begun:**

| Record | Outbox that says it is durable (`FileOutbox`) | Any other outbox, the default among them |
|---|---|---|
| routine | kept in the outbox at once, without a post, and sent by the next run; posted when the outbox cannot take it | posted at once, breaker or not; when that fails, `Record` returns an error wrapping `ErrClosed` and the record goes to `DeadLetter` |
| privileged | as at any other time: posted, or `RecordPrivileged` returns an error; never buffered, never dead-lettered | the same |

An outbox of your own says it is durable by implementing `gdpr.DurableOutbox`
(`Durable() bool`); without that it is treated as ending with the process.

A `FileOutbox` has a record synced to disk, and its folder too, before it says it has taken it.
Windows, and a file system that cannot sync a folder, give the file sync only. A removal is not
synced, so after a power cut a record may be sent again; the sink takes a repeated `event_id`
once.

| Outbox | Records the sink did not take |
|---|---|
| `FileOutbox` | **kept** on disk and delivered by the next run over the same directory |
| `MemoryOutbox` (the default) | **lost** with the process: handed to `DeadLetter`, counted as `dropped`, and logged once with their number |
| your own | left in it; they survive if it is durable (say so with `Durable() bool`, see below) |

A process that is **killed** during a post loses the record being posted, even with a
`FileOutbox`, and everything in a `MemoryOutbox`.

> **Back-pressure contract.** On a sustained outage the routine path progresses
> sync → buffered → buffer-full → **error**. Treat routine-record errors as **non-fatal**
> for the user operation (log + continue) and alert on the `dropped` and `refused` outcomes of
> `gdpr_audit_records_total` instead — failing user reads on audit back-pressure inverts
> the graceful-degradation design.

> **The log is itself PII.** The envelope carries only identifiers, the operation, the
> lawful basis, and **bounded operational metadata** — never document content or unbounded
> free text. The client strips content-bearing attribute keys defensively and truncates
> every string attribute value to `MaxAttrValueLen` (256) runes, which bounds the permitted
> operational fields (`reason` / `what` / `recipient` — a ticket number, not a narrative);
> the publisher strips token-shaped keys. The calling system/tenant is derived by
> `access-audit` from the authenticated identity, never from the record body.

## Install

```sh
go get github.com/gmb-lib/go-gdpr-audit
```

See [`CHANGELOG.md`](./CHANGELOG.md) for what each release changed, and what it means for code that
already uses this library, before you bump.

## Usage

Provide a `Poster` (the authenticated synchronous POST — typically over `go-authbyte`),
construct the client with a **durable outbox**, run `Drain` in the background, and call
`Close` on shutdown (it stops the drainer and flushes, in the right order):

```go
import (
    "github.com/gmb-lib/go-gdpr-audit/gdpr"
    "github.com/gmb-lib/go-platform-kit/broker"
)

outbox, err := gdpr.NewFileOutbox("/var/spool/gdpr-audit", 1024) // survives crash/redeploy
// ...
client, err := gdpr.New(cfg, poster, gdpr.Options{ // cfg bound from the service's configuration
    Outbox:     outbox,
    DeadLetter: func(rec *broker.Envelope) { /* persist out-of-band */ },
    Logger:     logger,
})
// ...
go client.Drain(appCtx)         // background delivery of buffered records
defer client.Close(shutdownCtx) // stop drainer + flush, atomically ordered
```

Without `Options.Outbox` the client falls back to the **non-durable** in-memory buffer and
logs a warning — fine for dev, not for production.

Record accesses with the typed helpers — the event type, operation, lawful basis and
fail-policy are set for you:

```go
// Routine read (buffers on a transient blip):
client.DocumentAccessed(ctx, gdpr.Access{
    Actor:        broker.Actor{ID: ctx.User().ID(), Type: "user"},
    DataSubjects: []string{signerID},
    Resource:     broker.Resource{Type: gdpr.ResourceDocument, ID: docID},
    Operation:    broker.OpRead,
    LawfulBasis:  gdpr.BasisContract,
    Purpose:      gdpr.PurposeSigning,
    Channel:      gdpr.ChannelInteractive,
})

// Elevated access — fail-closed: abort the request if it can't be logged:
if err := client.OperatorAccess(ctx, gdpr.Operator{
    Actor:        broker.Actor{ID: operatorID, Type: "user"},
    DataSubjects: []string{subjectID},
    Resource:     broker.Resource{Type: gdpr.ResourceDocument, ID: docID},
    Reason:       "support ticket #42",
}); err != nil {
    return err // do not proceed with the privileged read
}
```

### Implementing the Poster

`Poster.Post(ctx context.Context, rec *broker.Envelope) error` is the authenticated POST to
`access-audit`. There is one road through it: `Post` is always given a plain context, never
the request's `*azugo.Context`, also while a request runs, so a type assertion for that never
succeeds.

| The record is posted | What the context carries |
|---|---|
| in the request, by `Record` or `RecordPrivileged` | the timeout; the request's values (correlation id, trace span), readable until the record call returns; not the request's cancellation |
| by the drainer or `Close`, out of the outbox | the timeout; no request's values — the correlation id is in `rec.CorrelationID` |

Do not keep the context after `Post` returns, and end the call when it ends: the client's
time limits work only then. A typical adapter over `go-authbyte`:

```go
type accessAuditPoster struct {
    auth *authclient.Client
    cfg  gdpr.Configuration
}

func (p accessAuditPoster) Post(ctx context.Context, rec *broker.Envelope) error {
    url := strings.TrimSuffix(p.cfg.Endpoint, "/") + "/v1/access-records"

    body, err := json.Marshal(rec)
    if err != nil {
        return err
    }

    // A DPoP-bound, service-token POST that takes a plain context.
    resp, err := p.auth.DoService(ctx, p.cfg.Audience, p.cfg.Scope, http.MethodPost, url, nil, body)
    if err != nil {
        return err
    }

    if resp.StatusCode/100 != 2 {
        // "returned <status>" is how the client sees a record the sink refuses.
        return fmt.Errorf("access-audit: POST %s returned %d", url, resp.StatusCode)
    }

    return nil
}
```

## Events

| Helper | `event_type` | Policy |
|---|---|---|
| `IdentityRead` / `Created` / `Updated` | `identity.*` | routine |
| `IdentityDeleted` | `identity.deleted` | fail-closed |
| `DocumentAccessed` | `document.access` | routine |
| `EnvelopeAccessed` | `envelope.access` | routine |
| `CoSignerInvited` | `envelope.cosigner_invited` | routine |
| `DSARReceived` | `dsar.received` | routine |
| `DSARFulfilled` | `dsar.fulfilled` | fail-closed |
| `Export` | `data.export` | fail-closed |
| `ErasurePurge` | `erasure.purge` | fail-closed |
| `OperatorAccess` | `access.privileged` | fail-closed |
| `Record` / `RecordPrivileged` | *(any)* | routine / fail-closed |

A privileged/break-glass access is *also* a NIS2-audit security event — emit it via
[`go-sec-events`](https://github.com/gmb-lib/go-sec-events) too. Signing-evidence events go through
[`go-eidas-audit`](https://github.com/gmb-lib/go-eidas-audit).

## Configuration

Bound as a sub-configuration of the consuming service:

| Env | Default | Purpose |
|---|---|---|
| `ACCESS_AUDIT_URL` | — | `access-audit` base URL (used by the Poster). |
| `ACCESS_AUDIT_AUDIENCE` | — | `access-audit` service `aud` for the outbound token. |
| `ACCESS_AUDIT_SCOPE` | — | OAuth scope for the write call. |
| `ACCESS_AUDIT_TIMEOUT` | `5s` | Per-post timeout. |
| `ACCESS_AUDIT_OUTBOX_CAPACITY` | `1024` | Local fallback buffer size. |
| `ACCESS_AUDIT_MAX_RETRIES` | `5` | Not used: a buffered record is retried until stored or refused. |
| `ACCESS_AUDIT_RETRY_BACKOFF` | `1s` | First wait between drain tries (doubles up to 5 minutes, jittered). |
| `ACCESS_AUDIT_BREAKER_THRESHOLD` | `3` | Consecutive failures that trip the breaker (`0` disables). |
| `ACCESS_AUDIT_BREAKER_COOLDOWN` | `10s` | How long the breaker stays open before re-probing. |

The default `MemoryOutbox` is per-pod and **non-durable**; production services should use
`gdpr.NewFileOutbox` (shipped, disk-backed, crash-recovering) or a DB-backed `Outbox`, plus
a `DeadLetter` sink for records the client gives up on.

## Develop

```sh
go build ./...
go test ./...
go vet ./...
```

## Contributing

Bug reports and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) names the gate a
change has to pass, what a change to this library needs, and the sign-off every commit carries.

Suspected vulnerabilities go through the private route in [SECURITY.md](SECURITY.md) — never a
public issue.

## License

MIT — see [LICENSE](./LICENSE).
