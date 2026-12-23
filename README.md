# JetStream Pizza

A small pizza store game that shows every part of [laravel-nats](https://github.com/danielmichaels/laravel-nats). Order a pizza, cook it in the kitchen, drive it to the house, and watch each NATS message go over the wire at the bottom of the page.

The store is open to anyone. There are no accounts and no free text: each visitor gets a generated name, and bots fill in for anyone who walks away.

## What it shows

| Store part | laravel-nats feature |
| --- | --- |
| Each order is a workflow: wait for a cook, bake, wait for a driver, drive, wait for a rating | Durable workflows on the NATS queue (`orders.deliver`) |
| A cook or driver claims an order | Workflow resume, guarded by a cache lock (`$KV.LARAVEL_LOCKS.pizza.claim.orders.<id>.kitchen`) |
| The oven timer and the bot that takes over after 30 seconds | Delayed jobs and timed waits (`laravel.queues.delayed.default.<id>`) |
| Receipts print once, even when a message arrives twice | Durable subscription and a job with a deduplication ID |
| Delivered count and average delivery time | Durable subscription that replays from the start into cache counters |
| Price quote when you order | Request and reply (`pizza.pricing.quote`) |
| Which services are running, on the Stats page | NATS service discovery: each service with a `Version` answers `$SRV.STATS` |
| Live driver position on the map | Core NATS publish (`pizza.drivers.location`) |
| The order and its message are saved together | Transactional outbox |
| The menu | Cache (`cache.Remember`) on JetStream KV |
| Your guest name | Sessions on JetStream KV |
| Half the guests can't see the Hawaiian | Feature flag on JetStream KV |
| Order limits per guest and per IP address | Rate limits on JetStream KV |
| Lunch and dinner rushes, and the nightly reset | Scheduler with a single runner, a task gated by `When`, and a cache key with a TTL (`pizza.rush`) |
| DoorTrash, Youber Eats and Postmeh quote, and the kitchen books the cheapest | `RequestMany` to one queue group per courier (`pizza.couriers.quote`), typed booking subjects, service error codes, and `nats:listen --service` |
| Courier refusals, on the Stats page | `Event` turns a NATS message (`pizza.couriers.<courier>.refused`) into a Laravel event for a listener |
| Who is online, on the Stats page | A KV bucket with a TTL, and a watcher |
| The audit log | Queue group subscription with set concurrency |

The pages update over Server-Sent Events with [Datastar](https://data-star.dev). The NATS wire shares one wildcard subscription across open pages. It shows store activity, including pricing requests and replies, alongside samples of infrastructure traffic such as cache and session operations. The counter includes messages skipped from the display. Every cache key and lock is a subject token under `CACHE_PREFIX=pizza.`, so a wildcard such as `$KV.LARAVEL_LOCKS.pizza.claim.orders.1.*` matches every claim on order 1, and `laravel.queues.jobs.>` matches every ready job. The wire redacts private identifiers, but this demo should only run on its own NATS account.

The order form reserves its ID for five minutes before checking rate limits. Only the first submission can dispatch a job. A unique database index also protects against worker redelivery after a commit. The till and delivery counters each remember recent order IDs for 15 minutes so a retry updates neither the count nor the totals twice. Replays beyond that window can count again.

The worker checks the 50-order limit inside the same SQLite write transaction that creates the order. If the kitchen fills while a job waits, the shared feed alerts the guest. A notice stays in the cache for up to a minute so a reconnecting guest can see it.

The workflow sleeps for the 12-second drive, freeing the worker for other jobs. Once a second the scheduler reads active deliveries and publishes each driver's position on `pizza.drivers.location`. A missed tick skips a map update without delaying the delivery.

## Run it locally

You need Go 1.27.

```sh
cp .env.example .env
go run . key:generate --show   # put the key in APP_KEY
go build -o app .
bash deploy/start.sh
```

Open http://localhost:8000. `deploy/start.sh` wipes the database and the NATS data, runs the migrations, and starts the web server, the queue worker, two `nats:listen` processes, and the scheduler. One listener runs the store's subscriptions and its pricing (`--service=store --service=pricing`). The other runs the three couriers, DoorTrash, Youber Eats and Postmeh, as third parties (`--service=doortrash --service=youber --service=postmeh`). The five processes share one embedded NATS server in `storage/nats`.

Pricing and the three couriers advertise themselves to NATS service discovery. While the store runs, any NATS micro tool can find them:

```sh
nats micro ls
nats micro info pricing
nats micro stats doortrash
```

After you change a `.templ` file, run `go tool templ generate -path views`.

## Deploy to Fly

The store runs on one always-on machine with no volume. Each start, including the nightly reset at 06:00 UTC, opens a fresh store.

Every push to `main` deploys with GitHub Actions. Set it up once:

```sh
fly apps create laravel-nats-pizza --org personal
fly secrets set --stage -a laravel-nats-pizza APP_KEY="$(go run . key:generate --show)"
fly tokens create deploy -a laravel-nats-pizza --expiry 8760h | gh secret set FLY_API_TOKEN
```

The deploy token works only for this app and lasts a year. Run **Deploy** from the Actions tab to deploy without a push, or `fly deploy --ha=false` from a checkout.

Direct connections ignore forwarded headers by default. Set `TRUSTED_PROXY` to your reverse proxy’s IP address or CIDR if you run one. The Fly configuration trusts the immediate proxy with `*`, so keep port 8000 behind the Fly proxy to protect IP rate limits.

Keep it on one machine. The embedded NATS server and SQLite live on that machine.
