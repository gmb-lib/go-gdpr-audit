# Changelog

Notable changes to this library, newest first. Versions are git tags; this file is written
for whoever bumps the dependency — what changed, and what it means for code that already
uses it.

## v1.6.0

**A record given while the service stops, or kept in a `FileOutbox` through a power cut, is no longer lost without a
word.** No existing signature changes. Two things to look at: an outbox of your own, and your `Poster`.

### What to do

- **If you pass an outbox of your own that is durable**, add `Durable() bool` returning `true`. Without it the client
  treats it as ending with the process: records given once `Close` has begun are posted at once and not put into it.
- **Remove the `ctx.(*azugo.Context)` branch from your `Poster`, if it has one.** It never runs: `Post` has always been
  given a plain context. The other road, the one that runs, is the only one needed. The README and the comment on
  `Poster` showed the branch; both now show the one road. Nothing behaves differently when you remove it.

### Added

- `ErrClosed` and `DurableOutbox`. `FileOutbox` is a `DurableOutbox`.

### Changed

- **A routine record given once `Close` has begun**, with a `MemoryOutbox` (the default) or any outbox that does not say
  it is durable, is posted at once, circuit breaker or not. When that fails, `Record` returns an error wrapping
  `ErrClosed` and the record goes to `DeadLetter`. It used to be put into the outbox, where nothing sent it, and
  `Record` returned `nil`. With a durable outbox such a record is no longer posted first: it goes to the outbox at once,
  so that a process that ends does not lose it, and the next run sends it.
- **Privileged records behave as before**, during `Close` and after it: posted, or an error; never buffered or
  dead-lettered.
- `Drain` called once `Close` has begun returns at once.
- When its context ends, `Close` waits up to half a second more for the drainer to put back the record it holds.
- A `FileOutbox` syncs each record and its folder before it says it has taken it, so buffering takes longer.

### Fixed

- A `FileOutbox` did not sync what it wrote: a power cut could lose a record it had taken. New spool folders are synced
  too.
- A `FileOutbox` that could not remove a file it had to take back said nothing about it.
- Two `Close` calls at once, `Drain` beside `Close`, or `Flush` beside the drainer could wait until the context ended or
  leave the drainer running.
- `Close` could end while a record was still on its way into a `MemoryOutbox`, or while the drainer was about to put one
  back, and that record was then lost without a line or a `DeadLetter` call.

## v1.5.0

**A buffered access record is no longer given up.** No signature changes and nothing to change in code; read what
behaves differently.

### Changed

- **The drainer retries without limit.** It used to drop a record after `MaxRetries` (5) tries, so a sink outage of a
  few seconds lost every record buffered in it. `MaxRetries` and `ACCESS_AUDIT_MAX_RETRIES` are still accepted and now
  do nothing.
- **The wait between tries starts at 1s (was 500ms) and doubles up to 5 minutes (was 30s).** After a long outage,
  delivery can start up to 5 minutes after the sink is back. A service that sets `ACCESS_AUDIT_RETRY_BACKOFF` keeps its
  own first wait.
- **The outbox now fills during a long outage.** Once it is full, `Record` returns an error for each new record, as
  before, until there is room. Size the capacity for the outage you want to ride out.
- **A record the sink refuses as invalid (`400`, `413`, `415`, `422`) is not retried.** One error line with its
  `event_id` and the status, the new `refused` outcome of `gdpr_audit_records_total`, a call to `DeadLetter`, and with a
  `FileOutbox` a file in `<spool>/refused/` that you clear yourself. `Record` returns `nil` for it, as it did when it
  buffered it. The status is read from a `StatusCode() int` method on the `Poster`'s error, or from a text ending in
  `returned <status>`: check that your `Poster` says it one of these ways.
- **`Close` and `Flush` no longer drop what the sink does not take.** It stays in the outbox; `Flush` returns an error
  wrapping the last failure (it returned `nil`) and stops after three failures in a row. What a `MemoryOutbox` still
  holds after `Close` is lost with the process: it goes to `DeadLetter` and one error line gives the number.
- **Stopping the drainer cuts short a post in progress.** The record is put back and may be posted again, so the sink
  must take a repeated `event_id` without storing it twice.
- **Log lines:** records dropped on a full outbox are reported by their number (at most one line a minute) instead of
  one warning each; a dropped record is logged at error level (was warning).

- **While records wait for the sink** a line with their number and the oldest one's age is logged at most once every
  15 minutes, at error level once the oldest is over an hour old.

### Fixed

- A `FileOutbox` removed a spool file it could not read, and lost the record without a line. A file is now removed only
  after it was read and decoded: an unreadable one stays and is tried again, an undecodable one is moved to
  `<spool>/refused/`. `Dequeue` returns an error for both (it used to pass over them).
- Cancelling the drainer's context while the sink was away could keep `Drain` running, taking out and putting back the
  same records.

## v1.4.0

**Brings Azugo v0.53** (through go-platform-kit v1.16.0). No source change in this library.

### Changed

- **go-platform-kit v1.16.0, Azugo v0.53.0 and Azugo Core v0.52.2**, with the remaining dependency graph refreshed. A
  service that takes this version inherits them. Read go-platform-kit v1.16.0's entry for what Azugo v0.53
  changes for a service (a proxy listed by address stays trusted, `ctx.JSON` writes into a pooled buffer that must not
  be kept past the response, `ctx.Accepts` honours `q` weights).

## v1.3.0

**Requires Go 1.27.5** (was 1.27.4) **and brings Azugo v0.52** (through go-platform-kit v1.15.0). No source change in
this library.

### Changed

- **go-platform-kit v1.15.0, Azugo v0.52.1, Azugo Core v0.52.1 and fasthttp v1.83.0**, with the remaining dependency
  graph refreshed. A service that takes this version inherits Azugo v0.52: read go-platform-kit v1.15.0's entry for what
  it changes (cookies secure by default and `CookieDefaultSecurity()` removed, the request context after the request
  ends, forwarded headers read from the right).

## v1.2.0

**Requires Go 1.27.4** (was 1.27.3) **and brings Azugo v0.50.** No source change in this library: every exported symbol, signature and behaviour is as in v1.1.8.

### Changed

- `github.com/gmb-lib/go-platform-kit` → v1.13.0.
- Azugo v0.50.2, Azugo Core v0.50.1 and fasthttp v1.79.0, with the remaining dependency graph refreshed. A service that takes this version inherits Azugo v0.50: `ctx.Body.Bytes()`, `ctx.Form.Values()`, `StringOptional()`, `FileOptional()` and `Files()` now return `(value, error)` and stop the build until the error is handled (answer it with `ctx.Error(err)`); the framework holds a request body to a limit (the route's `ctx.SetMaxBodySize`, else `SERVER_MAX_REQUEST_BODY_SIZE`, else 4 MiB) and answers 413 over it, so a route that takes larger uploads must set its own; a form or multipart body is read only when a handler asks for it; a gzip multipart body is held to the limit after unpacking.

## v1.1.8

### Fixed

- **A record queued during an access-audit outage could name another request's resource or
  person.** A routine record the access audit cannot take at once is queued and posted later.
  It kept the values the handler read off the request as given (a route's document or envelope
  id, the data subject, the correlation id), and those point into a buffer the server reuses for
  the next request on the connection, so the record could be posted naming whatever that next
  request carried. The client now copies a record before it queues it or hands it to a
  `DeadLetter` sink. A record posted at once was never affected, and neither was a record the
  file outbox spooled, since it writes its own copy. Update to take the fix; no code change is
  needed.

### Changed

- `go-platform-kit` → v1.11.6, whose correlation middleware now keeps the correlation id as the
  request's own copy, and the indirect `goccy/go-json` → v0.12.0.

## v1.1.7

This release requires **Go 1.27.3** (was 1.27.2). Raise your own module's `go` directive before upgrading.
No library source or public API changed.

### Changed

- `azugo.io/azugo` → v0.40.2, `azugo.io/core` → v0.40.1, `go-platform-kit` → v1.11.5,
  and `fasthttp` → v1.77.0. Their transitive dependencies were refreshed.

## v1.1.6

A security and dependency release with two things to act on: **this library now needs Go 1.27.2**,
and it **requires azugo v0.40.0 and go-platform-kit v1.11.4**, which your service inherits when it
takes this version. No source changed here and nothing it does behaves differently.

### Changed

- **The module declares `go 1.27.2`** (was `1.27.0`). Go 1.27.2 and `golang.org/x/net` v0.61.0 fix
  vulnerabilities that this library's code reaches under the old set. `govulncheck` found six it
  calls before the move and none after it: GO-2026-6603, -6608, -6611, -6612, -6613 and -6617, in
  `net/http`, `net/textproto`, `mime/multipart` and `golang.org/x/net`. Raise your own module's `go`
  directive to `1.27.2`; from there the go command downloads and uses that toolchain by itself. CI
  that reads `go-version-file: go.mod` follows with no workflow edit.

- **`azugo.io/azugo` and `azugo.io/core` → v0.40.0** (were v0.38.1), with **`go-platform-kit` →
  v1.11.4**. Nothing in this library's API changed with them. What azugo v0.40.0 changes for a
  service (outbound calls stop at the request deadline, cookies found by their bare name, `303`
  after a non-GET redirect, a wider cache interface, one more cache at start) is listed in the
  `go-platform-kit` v1.11.4 notes.

### Notes

- **Also moved:** `fasthttp` → **v1.75.0**, `golang.org/x/net` → **v0.61.0**, and the indirect
  modules that came with the platform kit, OpenTelemetry → v1.47.0 and gRPC → v1.84.0 among them.

- **CI's linter moved to golangci-lint v2.14.0** (was v2.13.1). The earlier release cannot read Go
  1.27.2's compiled standard library and stops before linting anything. CI's pinned GitHub Actions
  also moved to their current commits. No code changed with either.

- The gate is green on Go 1.27.2: `go mod verify`, `go mod tidy -diff`, build, vet, `gofmt`,
  golangci-lint v2.14.0, `go test -race` with **0 races**; `govulncheck` reports nothing this library
  calls.

## v1.1.5

Dependency maintenance with one thing to act on: **this library now needs Go 1.27**. No source
changed here and nothing it does behaves differently — but the platform kit moves two patch
releases in one step, and one upstream behaviour change rides along with it. See *Notes*.

### Changed

- **The module declares `go 1.27.0`** (was `1.26.6`), so your own module has to be on Go 1.27
  before it can build against this one. A dependency's `go` line does **not** make the go command
  fetch a newer toolchain for you — measured both ways: a consumer whose own `go` directive is
  lower stops with a `requires go >= 1.27.0 (running go 1.26.6)` error, and it stops there with
  `GOTOOLCHAIN` on its `auto` default just as it does under `local`. Raise your own `go` directive
  to `1.27.0` first; from there the go command downloads and uses the 1.27 toolchain by itself, so
  nobody has to install Go by hand. CI that reads `go-version-file: go.mod` follows the bump with
  no workflow edit — a workflow naming a Go version in the YAML needs that line changed.

### Notes

- **`github.com/gmb-lib/go-platform-kit` → v1.11.3** (was v1.11.1), and with it the framework:
  `azugo.io/azugo`, `azugo.io/core` and `azugo.io/opentelemetry` → **v0.38.1**,
  `github.com/valyala/fasthttp` → **v1.74.0**. Nothing this library takes from any of them moved —
  it has no metrics code and touches fasthttp only in a test.

  **One thing in that framework release is visible to your monitoring, not to your code, and it
  arrives with nothing to opt into.** From azugo v0.38.1 the metrics endpoint no longer negotiates
  OpenMetrics: a scraper sending `Accept: application/openmetrics-text` is answered
  `Content-Type: text/plain; version=0.0.4; charset=utf-8` with no `# EOF` terminator, where it used
  to get the OpenMetrics format. **The metric names, labels and values are unchanged.** It reaches a
  service through the platform kit, which binds azugo's metrics configuration — so if your scrape
  configuration demands the OpenMetrics content type, or treats a missing `# EOF` as a truncated
  scrape, **check it before you deploy**.

- **One module leaves the dependency graph and another joins it**, both transitively through
  fasthttp: `github.com/andybalholm/brotli` is gone and `github.com/molecule-man/go-brrr` v1.1.0
  provides the brotli implementation in its place. Also moved indirectly:
  `go-playground/validator/v10` → v10.30.4, `klauspost/compress` → v1.20.0, `golang.org/x/crypto` →
  v0.57.0, `x/net` → v0.59.0, `x/sys` → v0.48.0, `x/text` → v0.42.0, and the
  `google.golang.org/genproto/googleapis/{api,rpc}` snapshots → 20260911204522. Nothing in this
  library calls any of them directly.

- The repository gained a code of conduct, and the advisory DCO workflow was removed now that the
  sign-off is enforced by the organisation's app together with a branch ruleset. What a contribution
  has to carry is unchanged.

- The gate is green on the new set: `go mod verify`, `go mod tidy -diff`, build, vet, `gofmt`, and
  `go test -race` with **0 races**; `govulncheck` finds nothing.

## v1.1.4

### Changed

- **`azugo.io/azugo` and `azugo.io/core` → v0.38.0, `github.com/gmb-lib/go-platform-kit` →
  v1.10.0.** No source change here: the platform-kit release is additive — a size cap on a
  JetStream stream, which this library does not configure — and nothing else reaches this code.

  One thing in the framework release is worth knowing if you use azugo directly: `user.Basic`'s
  `MarshalJSON` **moved to a pointer receiver**, so marshalling a `Basic` *value* silently produces
  default field JSON instead of the custom form — no compile error.

### Notes

- The repository gained the open-source kit it was missing — `SECURITY.md`, `CONTRIBUTING.md`,
  a secret-scan configuration and the README sections pointing at them — plus this file.

---

The entries below were **reconstructed from git history** rather than written at the time, so they
say what each tag contains, not why it was decided.

## v1.1.3 · v1.1.2 · v1.1.1

- Dependency updates only.

## v1.1.0

- No library change: continuous-integration and linter configuration, a dependency-review workflow,
  and dependency updates. The API is identical to v1.0.2.

## v1.0.2 and earlier

- Not reconstructed. See the git history and the tag list.
