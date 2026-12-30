# JetStream Pizza

A small pizza store game that shows every part of [laravel-nats](https://github.com/danielmichaels/laravel-nats). Before you copy from it, read [what is only for the demo](#what-is-only-for-the-demo). Order a pizza, cook it in the kitchen, drive it to the house, and watch each NATS message go over the wire at the bottom of the page.

The store is open to anyone. There are no accounts and no free text: each visitor gets a generated name, and bots fill in for anyone who walks away.

## What it shows

| Store part | laravel-nats feature |
| --- | --- |
| Each order is a workflow: wait for a cook, bake, wait for a driver, drive, wait for a rating | Durable workflows on the NATS queue (`orders.deliver`) |
| A cook or driver claims an order | Workflow resume, guarded by a cache lock (`$KV.LARAVEL_LOCKS.pizza.claim.orders.<id>.kitchen`) |
| The oven timer, the drive, and the minute to leave a rating | Delayed jobs and a timed wait (`laravel.queues.delayed.default.<id>`) |
| Receipts print once, even when a message arrives twice | Durable subscription and a job with a deduplication ID |
| Delivered count and average delivery time | Durable subscription that replays from the start into cache counters |
| Price quote when you order | Request and reply (`pizza.pricing.quote`) |
| Which services are running, on the Stats page | NATS service discovery: each service with a `Version` answers `$SRV.STATS` |
| Live driver position on the map | Core NATS publish (`pizza.drivers.location`) |
| The order and its message are saved together | Transactional outbox |
| Guests spend the till on upgrades, and two of them can't spend the same money | Compare-and-swap on one cache value, and an upgrade as a cache key with a TTL (`pizza.upgrade.hot-oven`) |
| Guests earn tips, and the leaderboard updates on every open page | A stored event sent through the outbox (`pizza.tips.earned`), a durable subscription that saves each tip once, and a live message (`pizza.tips.paid`) |
| The menu | Cache (`cache.Remember`) on JetStream KV |
| Your guest name | Sessions on JetStream KV |
| Half the guests can't see the Hawaiian | Feature flag on JetStream KV |
| Order limits per guest and per IP address | Rate limits on JetStream KV |
| Lunch and dinner rushes, and the nightly reset | Scheduler with a single runner, a task gated by `When`, and a cache key with a TTL (`pizza.rush`) |
| DoorTrash, Youber Eats and Postmeh quote, and the kitchen books the cheapest | `RequestMany` to one queue group per courier (`pizza.couriers.quote`), typed booking subjects, service error codes, and `nats:listen --service` |
| Courier refusals, on the Stats page | `Event` turns a NATS message (`pizza.couriers.<courier>.refused`) into a Laravel event for a listener |
| Who is online, on the Stats page | A KV bucket with a TTL, and a watcher |
| The log of order changes | Live queue group subscription with set concurrency |

## Spend the till

Every order pays into one till, which holds up to $3,000. Any guest can spend it on an upgrade for the whole store, once a minute:

| Upgrade | Price | Effect | Lasts |
| --- | --- | --- | --- |
| Hotter oven | $500 | New pizzas bake in 10 seconds, not 20 | 3 minutes |
| Van driver | $1,000 | When every courier is full, the store's van leaves at once | 5 minutes |
| Flash sale | $2,000 | A rush starts now | 2 minutes |

`Buy` in `pizza/till.go` adds the upgrade's cache key first, so only one guest can start it, and then takes the money. If the till is short, it removes the key again. A purchase is announced to every open page on `pizza.till.spent`.

## Earn tips

Cook or drive someone else's order, and you get a tip when it arrives. The day's best ten guests are on the leaderboard under the menu.

| Part of the tip | Amount |
| --- | --- |
| The order arrives | $1 for the cook and $1 for the driver |
| You claimed it fast | Up to $2 more. It shrinks to nothing over 30 seconds, when a bot takes the order |
| The customer's rating | $1 more for four stars, $2 more for five |
| You claimed it during a rush | Everything doubles |

Bots earn nothing, and nobody earns a tip on their own order. Bot customers leave ratings too: five stars within 38 seconds, four within 45, three within 60, two within 90, and one after that. A hotter oven saves 10 of those seconds. The tips are in `pizza/tips.go`. They live in the database, with a unique index on the order, the job and the reason, so a message that arrives twice pays once, however late it is.

## Where the code is

| Directory | What it holds |
| --- | --- |
| `pizza/` | The store: orders, prices, the delivery workflow, messages, and the handlers for NATS messages. Start here |
| `handlers/` | One package per page or form, as in the Laravel for Go starter kit |
| `demo/` | Everything simulated: the couriers, the bots, the printer that jams, and the nightly reset. The store never imports it |
| `live/` | The live pages and the NATS wire |
| `bootstrap/app.go` | Where the store, the demo and laravel-nats are connected |

On an order's page, each `</>` button shows the Go code behind that step, with the comments that explain it.

## Which kind of message to use

Ask what happens if nobody is listening when the message is sent.

| If a missed message | Use | In the store |
| --- | --- | --- |
| Doesn't matter, because a newer one replaces it | A live message: `Publish`, or `PublishOn` on a Laravel event | Driver positions, order changes |
| Loses work that must happen | A stored message: `PublishDurableOn` or `PublishDurable`, with a `Durable` subscription | `OrderPlaced` prints the receipt, `OrderDelivered` frees the driver, `TipsEarned` pays the crew |
| Leaves the caller without an answer it needs now | A request with a deadline and a fallback | Price quotes, courier bookings |

**Add the outbox when a message describes a database change.** The order, its messages and its workflow commit together, so a crash can't save an order that nobody hears about. The outbox applies to live and stored messages alike.

**Give anything that can be retried a unique reference.** The outbox sends a saved order's message, but it doesn't stop a retry from saving the order again. Each order form has an ID, and a unique index on `form_id` turns a repeated job into the same order. See [when the commit reply is lost](https://github.com/danielmichaels/laravel-nats/blob/v0.11.2/docs/outbox.md#when-the-commit-reply-is-lost).

**Expect to handle a stored message twice.** JetStream delivers at least once, so each handler checks for work that is already done.

**Use one queue group per answer you want.** NATS gives each request to one member of a queue group. Each courier quotes in its own group, so one request gets three prices, even when a courier runs several processes. Copies of one service share a group and split the work.

**Receive a message with `Subscribe`.** Use `Event` when Laravel listeners should handle it, as the store does with courier refusals. Don't use `Event` for an event that the same app dispatches, or its listeners run twice.

## What is only for the demo

To remove the simulation, delete `demo/` and the two `demo` calls in `bootstrap/app.go`. The board also reads `demo.BotAfter` for its "bot in" countdown, the "View Go code" button shows `demo/couriers.go`, and `deploy/start.sh` runs the couriers.

| The demo | In your app |
| --- | --- |
| `deploy/start.sh` deletes the database and all NATS data at every start, and `demo.Schedule` exits at 06:00 UTC to reset the store | Keep both. Remove the `rm` line and the nightly reset |
| One machine runs an embedded NATS server and SQLite | Set `NATS_URL` to a NATS cluster and `cfg.Replicas = 3`, and use a shared database. See [production](https://github.com/danielmichaels/laravel-nats/blob/v0.11.2/docs/production.md) |
| One script runs all five processes, and stops them all when one exits | Run each command as its own service, so each restarts and scales alone |
| `fly.toml` gives the processes 25 seconds to stop, because the next start deletes the queue anyway | Give each queue worker 75 seconds more than your longest job. In a NATS outage, it can need that long to claim a job and to delete it afterwards. See [failure cases](https://github.com/danielmichaels/laravel-nats/blob/v0.11.2/docs/queues.md#failure-cases) |
| `demo.Configure` limits the queue and session streams, which drop the oldest entries when full | Leave them unset, and limit the storage of the NATS account |
| The couriers in `demo/couriers.go` play other companies, but share the store's binary, cache and NATS account | Give another company its own app and [NATS account](https://github.com/danielmichaels/laravel-nats/blob/v0.11.2/docs/production.md#protect-request-and-reply-subjects), and share only subjects and JSON |
| The web server subscribes to `>` to show the NATS wire | Grant each process only the subjects it needs. A `>` subscriber also makes a request to an offline service time out, where NATS would otherwise fail it at once |
| The till and delivery totals live in the cache | Count them in the database, with a unique order ID, as `payTips` does |
| The receipt printer jams on purpose, and bots order, cook and drive | Leave out `demo/`. An order then waits until a person claims it |

## How it works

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

After you change a `.templ` file, run `go tool templ generate`.

Run the tests with `go test ./...`. `tests/feature/nats_test.go` tests messages against a real NATS server inside the test, so it needs no setup.

## Deploy to Fly

This deploys the demo. The store runs on one always-on machine with no volume. Each start, including the nightly reset at 06:00 UTC, opens a fresh store.

Every push to `main` deploys with GitHub Actions. Set it up once:

```sh
fly apps create laravel-nats-pizza --org personal
fly secrets set --stage -a laravel-nats-pizza APP_KEY="$(go run . key:generate --show)"
fly tokens create deploy -a laravel-nats-pizza --expiry 8760h | gh secret set FLY_API_TOKEN
```

The deploy token works only for this app and lasts a year. Run **Deploy** from the Actions tab to deploy without a push, or `fly deploy --ha=false` from a checkout.

Direct connections ignore forwarded headers by default. Set `TRUSTED_PROXY` to your reverse proxy’s IP address or CIDR if you run one. The Fly configuration trusts the immediate proxy with `*`, so keep port 8000 behind the Fly proxy to protect IP rate limits.

Keep it on one machine. The embedded NATS server and SQLite live on that machine.
