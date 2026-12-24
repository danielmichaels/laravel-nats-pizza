# Store load test

`run.sh` builds the store, starts its five processes in a new directory
under a limit of half a CPU and 256 MB in total, with their own HTTP and
embedded NATS ports, and runs the load test from outside that limit. Every
run starts with an empty store. It needs `sudo` and `systemd-run`.

```sh
# Eight readers on /, with 0, 100, 200 and 0 store viewers, three 60 s runs each.
deploy/loadtest/run.sh -stages 0,100,200,0

# Mixed: 100 stats viewers, readers on the store, stats and order pages, an
# order every 4 s, half the viewers reconnecting every 30 s, and two streams
# that are never read.
deploy/loadtest/run.sh -page stats -stages 100 -repeat 1 -dur 15m \
	-paths /,/stats,/orders/ -orders 4s -reconnect 30s -stall 2
```

Set `CPU=100%` for a whole CPU, and `PORT` to run two at once. Each row
reports reads per second, read latency, errors, viewers that got a rate
patch at least every three seconds, streams that ended without the test
closing them, the longest gap between rate patches, data received, CPU
use, throttled periods and peak memory. The store logs `live feed` once a
minute with its viewers, evicted viewers, NATS drops and board loads.

## Results, 17 December 2026

Measured in an orb with one shared CPU, the store limited to 50% of it and
256 MB. "Before" is main with the feed log, "after" adds the stale board,
the quote timeout and the heartbeat. Each cell is three 60 s runs.

| Store viewers | Reads/s before | Reads/s after | p95 ms before | p95 ms after | p99 ms before | p99 ms after |
|---|---|---|---|---|---|---|
| 0 | 458–545 | 436–495 | 49–52 | 50–53 | 53–56 | 54–57 |
| 100 | 418–449 | 408–414 | 52–56 | 54 | 58–67 | 69–74 |
| 200 | 405–421 | 394–411 | 56–58 | 56–58 | 72–74 | 90–97 |
| 0 again | 409–454 | 436–455 | 51–53 | 51–52 | 56–59 | 56–57 |

- Every viewer got a rate patch at least every 1.2 s in every run. No
  stream ended, NATS dropped nothing, and no read failed. Peak memory was
  115 MB before and 113 MB after.
- Reads fall by 10–25% over 15 minutes even with no viewers, so compare
  the same stage and run. Alternating fresh stores at 200 viewers for 45 s
  gave 494 and 505 reads/s before, 466 and 511 after, with p99 of 56–59 ms
  on both. The higher p99 after in the long run didn't repeat there.
- Mixed, after, 15 minutes: 371 reads/s, p95 61 ms, p99 104 ms, no errors,
  all 100 stats viewers ticking, 228 orders placed. The two unread streams
  were evicted in the second minute. Gaps over 2 s are the scripted
  reconnects. Peak memory was 117 MB, and the feed stopped when the last
  viewer left.
- With a wire viewer open and no pricing service, an order took more than
  15 s and its job timed out before. It now takes about 530 ms at the menu
  price. With the pricing service up, orders still get the surcharge reply.

## Stats viewers, 19 December 2026

Order updates used to render and send the full online table to each stats
viewer. The feed now renders it once when membership changes. Each stream
adds its own badges, and the browser updates connection times.

These are single runs on fresh stores with the default half CPU and 256 MB,
eight readers on `/` and an order attempt every four seconds.

```sh
deploy/loadtest/run.sh -page stats -stages 300 -repeat 1 -dur 30s -orders 4s
deploy/loadtest/run.sh -page stats -stages 500 -repeat 1 -dur 25s -orders 4s
```

| Stats viewers | Reads/s before → after | p95 ms before → after | Ticking before → after | Unexpected stream endings before → after |
|---|---:|---:|---:|---:|
| 300 | 136 → 283 | 89 → 72 | 296 → 300 | 0 → 0 |
| 500 | 6 → 232 | 5684 → 82 | 4 → 500 | 365 → 0 |

The old store was overloaded at 500 viewers. The throughput ratio at that
point does not predict the gain at lower loads. Both builds in this test
sent the whole table when someone joined or left.

## Store rendering, 19 December 2026

Starting with the shared stats feed above, each build adds one change to
the previous build. We tested fresh stores in order, then in reverse order,
with eight readers, 400 store streams, half a CPU and 256 MB.

```sh
deploy/loadtest/run.sh -page store -stages 400 -repeat 1 -dur 30s -orders 4s -paths /,/stats,/orders/
```

| Build | Reads/s forward / reverse | p99 ms forward / reverse |
|---|---:|---:|
| Shared stats feed | 310 / 233 | 281 / 419 |
| Cache seasonal SVG | 324 / 429 | 228 / 196 |
| Reuse render buffers and reduce copies | 399 / 391 | 225 / 199 |
| Share public order labels and totals | 411 / 420 | 166 / 188 |
| Patch changed cards and presence rows | 482 / 473 | 94 / 91 |

All 400 streams kept ticking with no read errors or lost streams. The
two runs vary too much to assign a precise throughput gain to each change.
For example, the buffer change improved throughput in only one pass.

To isolate render cost, we timed a warm page with two menu items and 12
orders, one owned by the viewer. These are medians of three 500 ms Go
benchmarks. The first three changes reduced render time from 515 to 302,
216 and 138 µs, respectively. Allocations fell from 379 to 310, 117 and
96 kB per page.

With all three changes active, moving one order from kitchen to oven cost
73.0 µs for a full board versus 9.2 µs for the patches. SSE data fell from
14,788 to 1,255 bytes. When a 501st viewer joined, preparing the full
presence table cost 892 µs versus 53 µs for the update to existing viewers
(52,000 versus 189 bytes of SSE data, excluding framing and personal badges).
New streams still receive a full snapshot.

After adding workflow step patches, we repeated the command once at each
CPU quota. At 50%, the store served 425 reads/s with p95 of 56.5 ms and
263 throttled periods in `cpu.stat`. With `CPU=100%`, it served 686 reads/s
with p95 of 23.9 ms and no throttling. Both runs kept all 400 streams live.
These are store streams; this test does not measure workflow stream speed.
