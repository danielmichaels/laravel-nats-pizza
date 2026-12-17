# Store load test

`run.sh` builds the store, starts its four processes in a new directory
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
