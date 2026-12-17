package pizza

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/date"
	"go.laravel.com/db"
	"go.laravel.com/queue"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

// Subscriptions are what nats:listen handles.
var Subscriptions = []laravelnats.Subscription{
	laravelnats.Subscribe(SubjectPlaced, queueReceipt).Durable("receipts"),
	laravelnats.Subscribe(SubjectDelivered, countDelivery).Durable("stats").ReplayAll(),
	laravelnats.Subscribe(SubjectPlaced, ring).Durable("till").ReplayAll(),
	laravelnats.Subscribe(SubjectChanged, audit).Queue("audit").Concurrency(4),
	laravelnats.Reply(SubjectQuote, Price),
}

// queueReceipt turns a stored OrderPlaced into a job. A message that
// arrives twice dispatches a job with the same deduplication ID, which the
// queue's stream drops.
func queueReceipt(ctx context.Context, e OrderPlaced) error {
	_, err := queue.DeduplicationID(fmt.Sprintf("receipt-%d", e.OrderID)).Dispatch(ctx, PrintReceipt{OrderID: e.OrderID})
	return err
}

// PrintReceipt prints the order's receipt once.
type PrintReceipt struct {
	OrderID int64 `json:"order_id"`
}

func (PrintReceipt) JobName() string { return "pizza.print-receipt" }

func (j PrintReceipt) Handle(ctx context.Context) error {
	_, err := db.Table("orders").WhereEq("id", j.OrderID).WhereNull("receipt_at").Update(ctx, db.Values{"receipt_at": date.Now(ctx)})
	return err
}

const (
	statsDelivered = "stats.delivered"
	statsSeconds   = "stats.seconds"
)

func countDelivery(ctx context.Context, e OrderDelivered) error {
	if _, err := cache.IncrementOrAdd(ctx, statsDelivered, 1, 24*time.Hour); err != nil {
		return err
	}
	_, err := cache.IncrementOrAdd(ctx, statsSeconds, int64(e.Seconds), 24*time.Hour)
	return err
}

// Stats are the delivered count and the average delivery time.
func Stats(ctx context.Context) (int64, time.Duration, error) {
	n, _, err := cache.Get[int64](ctx, statsDelivered)
	if err != nil || n == 0 {
		return 0, 0, err
	}
	secs, _, err := cache.Get[int64](ctx, statsSeconds)
	return n, time.Duration(secs/n) * time.Second, err
}

// The till keeps the day's running totals in one cache value. Its durable
// subscription replays every order placed today when it starts, and a
// message can arrive twice. So the value also holds the orders it rang up
// recently, and one compare-and-swap writes them with the totals: a failed
// write changes nothing, and a repeat finds its order already rung up.
const tillKey = "till.totals"

// tillRemembers is how long the till remembers an order. A message arrives
// again at most about ten minutes after its first delivery: five tries
// with up to six minutes of backoff and 30 s ack waits.
const tillRemembers = 15 * time.Minute

// Till is the money the store has taken today.
type Till struct {
	Orders, Pizzas, Surcharges, Delivery int64
}

func (t Till) Total() int64 { return t.Pizzas + t.Surcharges + t.Delivery }

// tillValue is what the cache holds. Rung is a slice, not a map, because
// compare-and-swap compares the encoded bytes, and map keys don't encode
// in a fixed order.
type tillValue struct {
	Till
	Rung []rungUp `json:"rung"`
}

// rungUp is an order that the till rang up At, in Unix seconds.
type rungUp struct {
	Order int64 `json:"order"`
	At    int64 `json:"at"`
}

func ring(ctx context.Context, e OrderPlaced) error {
	for {
		old, found, err := cache.Get[tillValue](ctx, tillKey)
		if err != nil {
			return err
		}
		if slices.ContainsFunc(old.Rung, func(r rungUp) bool { return r.Order == e.OrderID }) {
			return nil
		}
		now := time.Now().Unix()
		next := tillValue{Till: old.Till}
		for _, r := range old.Rung {
			if now-r.At < int64(tillRemembers/time.Second) {
				next.Rung = append(next.Rung, r)
			}
		}
		next.Rung = append(next.Rung, rungUp{Order: e.OrderID, At: now})
		next.Orders++
		next.Pizzas += e.Quote.Pizza
		next.Surcharges += e.Surcharge
		next.Delivery += e.Delivery
		var swapped bool
		if found {
			swapped, err = cache.CompareAndSwap(ctx, tillKey, old, next, 24*time.Hour)
		} else {
			swapped, err = cache.Add(ctx, tillKey, next, 24*time.Hour)
		}
		if err != nil || swapped {
			return err
		}
	}
}

// TillTotals reads the till.
func TillTotals(ctx context.Context) (Till, error) {
	v, _, err := cache.Get[tillValue](ctx, tillKey)
	return v.Till, err
}

func audit(ctx context.Context, e OrderChanged) error {
	slog.InfoContext(ctx, "order changed", "order_id", e.OrderID, "status", e.Status)
	return nil
}
