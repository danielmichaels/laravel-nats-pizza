# JetStream Pizza

This app demonstrates what laravel-nats can do. The live NATS wire is a core
part of the demo. Visitors should be able to follow an order and see how
Laravel features translate into real NATS operations.

## Keep the wire useful under load

- Preserve visibility beyond `pizza.>`. Show pricing requests and actual
  replies, durable events, queue jobs, workflow activity and claim locks.
  Include examples of cache, session, feature flag, rate limit, presence,
  scheduler and transactional outbox activity.
- Prioritise order activity. Sample repetitive reads and heartbeats, and
  suppress protocol noise such as empty replies and idle consumer polling.
  Keep the traffic counter based on observed traffic before display filtering.
- Protect guest and session IDs, CSRF tokens, IP addresses and other private
  data. Only expose subjects, headers and payloads that are safe for a public
  audience.
- When optimising SSE, share subscription, decoding, redaction and rendering
  work across viewers where possible. A single shared `>` subscription is a
  valid choice for this demo. Avoid removing useful examples solely to cut
  load. Keep personalised data and form tokens specific to each viewer.

## Skills

Load the relevant skill under `.agents/skills/` when working on these areas.
They come unchanged from the Laravel for Go starter kit
(github.com/laravel/go, branch `0.x`):

- `writing-laravel-go-apps` — Locating version-matched framework docs,
  application structure, handlers, and Go style.
- `database-and-models` — Models, queries, relationships, migrations, and
  factories.
- `validation-and-input` — Request bodies, query structs, and validation
  rules.
- `auth-and-authorization` — Authentication, policies, and permission checks.
- `queues-and-workflows` — Queued jobs, durable workflows, events, listeners,
  and scheduled tasks.
- `testing-laravel-go-apps` — Tests, fakes, and testing jobs and scheduled
  code directly.
- `upgrading-laravel-go` — Upgrading `go.laravel.com` with the bundled
  `docs/upgrade.md`.

This app is smaller than the starter kit. Where the skills name a different
layout, follow the existing code:

- Store logic, jobs, workflows, events, and listeners live in `pizza/`, and
  `bootstrap/app.go` registers them. There are no `actions/`, `jobs/`, or
  `services/` packages.
- Everything simulated lives in `demo/`: the couriers, the bots, the printer
  jam, the storage limits, and the nightly reset. `pizza/` must never import
  it, so a reader can copy the store without the simulation.
- `live/` keeps open pages up to date and builds the NATS wire. Handlers stay
  thin and call it.
- Pages are Templ components in `views/` with Datastar over SSE, not Inertia.
- There are no accounts. Visitors are generated guests, kept in the session.
- Feature tests are in `tests/feature/`, as in the starter kit. Tests of
  unexported code sit next to it, such as `live/wire_test.go`.
- The "View Go code" excerpts in `views/source.go` include the comment above
  each excerpt. Write that comment for a reader who is learning. When you move
  code, update the excerpt and the `go:embed` list in `main.go`.
