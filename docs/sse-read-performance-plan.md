# SSE and read performance plan

Keep the store responsive when many people watch it, when a dependency slows down, and when browsers reconnect. Preserve the teaching value of the wire described in [AGENTS.md](../AGENTS.md), including the shared `>` subscription, real pricing replies, sampled infrastructure traffic and redaction.

## Establish the baseline

The working tree is moving to a single store page. Confirm the routes and generated templates before starting. The current targets are `/`, `/stats`, `/orders/{order}` and streams for `store`, `stats` and `run`. Update obsolete viewer tests in [feed_test.go](../handlers/feed_test.go) if they still target the separate kitchen, drive and customer pages. Retain coverage for order-specific refreshes and viewer isolation.

Record a baseline using the workload below before changing behaviour. The earlier 6,493 GETs/s with 100 viewers measured the old dispatch page locally. The new store reads a personalised menu and renders recent deliveries, so compare like-for-like runs on the same revision of the UI.

## 1. Keep board reads moving during slow refreshes

Work in [snapshot.go](../handlers/snapshot.go), [pages.go](../handlers/pages.go) and [feed.go](../handlers/feed.go). Start with the board shared by the store and stats. Keep order writes, ownership checks, feature flags, guest-specific HTML and CSRF tokens outside the snapshot.

- Keep the last successful immutable value, its completion time, an invalidation generation and one in-flight refresh. Hold the lock only for state changes. Release it before SQLite or NATS calls.
- Keep the one-second freshness window. On expiry or invalidation, let one caller refresh while other callers immediately receive the previous value for up to ten seconds from its successful load. Prefer a request-scoped refresh initially so Laravel services remain available. Give the refresh a two-second budget, respecting earlier caller deadlines.
- On a cold start or past the stale limit, wait for the in-flight result or the caller's cancellation. Share failures and back off for one second before retrying. A cancelled refresh owner must allow another caller to retry without poisoning the cache.
- Preserve invalidations received during a load. Ensure SSE viewers that received old data see the new version on the next tick after a successful refresh, even if no further order event arrives. Retain periodic reconciliation for missed events and delayed totals.

**Acceptance.** Use a controlled clock and a blocked loader to prove concurrent warm readers return immediately, cold readers share one load, cancelled waiters exit, failures cannot cause serial retries, and stale data expires. Test invalidation during refresh and eventual SSE convergence. Run the race detector.

## 2. Bound pricing fallback while the wire is open

In [pizza/orders.go](../pizza/orders.go), wrap only the pricing request in a short child context. Start with 500 ms and check healthy quote latency under load. Cancel the child promptly and use the original context for subsequent database and workflow work. Propagate parent cancellation. Preserve the existing menu-price and delivery-fee fallback for pricing failures.

Document why this matters. A wildcard observer receives the request even if the pricing listener is absent. NATS can then wait for a reply instead of immediately signalling that there are no responders.

**Acceptance.** Exercise real NATS with and without a wire viewer, both with a healthy pricing listener and with no listener. Confirm a healthy surcharge and its real reply remain visible, missing pricing falls back within budget, and an expired parent cannot create an order. Preserve the transactional outbox.

## 3. Show when the live feed stops

Use [layout.templ](../views/layout.templ), [app.js](../public/app.js) and [app.css](../public/app.css). Keep Datastar in charge of reconnects.

- Use the existing per-second rate patch as the heartbeat. Include a changing tick attribute so repeated identical rates, including zero, remain observable after DOM morphing. Never infer connection health from the number of wire rows.
- After five seconds without a tick, show a visible connection warning and clear the obsolete rate. Restore the normal state on the next tick. Use neutral wording such as “Updates paused” if retries may have stopped.
- Keep one timer per document. Handle navigation, connection replacement, page restoration and hidden-tab timer throttling. Pausing the wire display should leave heartbeat detection running.
- Regenerate templates with `go tool templ generate -path views`.

**Acceptance.** Check a quiet store, constant rate, dropped connection, successful reconnect, exhausted retries, repeated navigation and background/foreground transitions in a browser. Confirm no duplicate streams or timers and no changes to the presence leave beacon.

## 4. Measure the whole store

Run the deployment image locally with all four processes sharing one CPU and 256 MB total, using disposable storage. The startup script wipes the database and NATS data. Isolate each run by container network or a unique `NATS_EMBEDDED_PORT`. Different HTTP ports alone do not isolate embedded NATS. Keep the load generator outside the resource limit. This approximates Fly's configuration without reproducing shared CPU scheduling.

1. Warm up, then run eight concurrent GET clients against `/` with 0, 100, 200 and finally 0 store viewers. Repeat each stage three times for at least 60 seconds. Count viewers receiving ticks throughout the run, not just successful HTTP handshakes.
2. Repeat with 100 stats viewers and a mixed workload of store, stats and workflow pages. Include active deliveries, reconnect bursts and a client that stops reading. Sustain the mixed workload for 15 minutes.
3. Record throughput, p95/p99 latency, errors, tick gaps, NATS drops, viewer evictions, refresh counts and duration, bytes sent, CPU throttling and peak total container memory. Distinguish intentional client closes from server failures. Confirm viewers and subscriptions return to baseline after disconnect.

**Proposed targets.** At 100 store viewers, retain at least 90% of same-run baseline throughput and keep p95 below twice baseline. Require no unexpected stream losses, NATS drops, application errors or OOM restarts during normal traffic. Report the first saturation point and memory headroom. Treat the thresholds and timeout values as starting points to check against measurements.

Run `go test -race ./...`, `go vet ./...` and `git diff --check` before merging. Keep the workload script and a short before/after summary with the work.

## Follow-ups driven by measurements

- If stats dominates CPU or bandwidth, keep the exact total and bound the visible list, or patch changed rows. Preserve the viewer's “you” marker and the KV presence demonstration.
- If stalled writers retain resources, investigate per-write deadlines in Laravel Go's SSE implementation. Closing a full outbound queue cannot interrupt an HTTP write already in progress. Avoid a whole-response timeout on long-lived streams.
- If background traffic is material, measure hidden-tab suspension, heartbeat frequency and browser-side row trimming separately. Check presence accuracy and navigation before changing defaults.
- Keep lightweight diagnostics that explain observed failures. Avoid logging payloads, session data or per-guest identifiers.
