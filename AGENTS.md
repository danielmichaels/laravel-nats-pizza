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
