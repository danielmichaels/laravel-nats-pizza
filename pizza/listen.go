package pizza

import (
	"context"
	"fmt"
	"log/slog"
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

// The till keeps the day's running totals in the cache. Its durable
// subscription replays every order placed today when it starts, and it
// rings each order up once, even when a message arrives twice.
var tillKeys = struct{ Orders, Pizzas, Surcharges, Delivery string }{
	"till.orders", "till.pizzas", "till.surcharges", "till.delivery",
}

// Till is the money the store has taken today.
type Till struct {
	Orders, Pizzas, Surcharges, Delivery int64
}

func (t Till) Total() int64 { return t.Pizzas + t.Surcharges + t.Delivery }

func ring(ctx context.Context, e OrderPlaced) error {
	first, err := cache.Add(ctx, fmt.Sprintf("till.rung.%d", e.OrderID), true, 24*time.Hour)
	if err != nil || !first {
		return err
	}
	for key, by := range map[string]int64{
		tillKeys.Orders: 1, tillKeys.Pizzas: e.Quote.Pizza, tillKeys.Surcharges: e.Surcharge, tillKeys.Delivery: e.Delivery,
	} {
		if _, err := cache.IncrementOrAdd(ctx, key, by, 24*time.Hour); err != nil {
			return err
		}
	}
	return nil
}

// TillTotals reads the till.
func TillTotals(ctx context.Context) (Till, error) {
	var t Till
	for key, into := range map[string]*int64{
		tillKeys.Orders: &t.Orders, tillKeys.Pizzas: &t.Pizzas, tillKeys.Surcharges: &t.Surcharges, tillKeys.Delivery: &t.Delivery,
	} {
		n, _, err := cache.Get[int64](ctx, key)
		if err != nil {
			return Till{}, err
		}
		*into = n
	}
	return t, nil
}

func audit(ctx context.Context, e OrderChanged) error {
	slog.InfoContext(ctx, "order changed", "order_id", e.OrderID, "status", e.Status)
	return nil
}
