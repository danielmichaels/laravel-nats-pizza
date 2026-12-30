package pizza

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/date"
	"go.laravel.com/db"
	"go.laravel.com/model"
	"go.laravel.com/queue"

	laravelnats "github.com/danielmichaels/laravel-nats"
	"github.com/danielmichaels/laravel-nats-pizza/models"
)

// ReceiptsConsumer remembers which orders the receipt printer has handled.
const ReceiptsConsumer = "receipts"

// StoreService runs as nats:listen --service=store. It has no version,
// because service discovery lists only replies.
var StoreService = laravelnats.Service{Name: "store", Subscriptions: []laravelnats.Subscription{
	laravelnats.Subscribe(SubjectPlaced, queueReceipt).Durable(ReceiptsConsumer),
	laravelnats.Subscribe(SubjectDelivered, countDelivery).Durable("stats"),
	laravelnats.Subscribe(SubjectPlaced, ring).Durable("till"),
	laravelnats.Subscribe(SubjectChanged, logChange).Queue("order-log").Concurrency(4),
	laravelnats.Event[CourierRefused](SubjectRefused).Queue("refusals"),
}}

// PricingService answers quotes. Its version advertises it to NATS service
// discovery.
var PricingService = laravelnats.Service{
	Name: "pricing", Version: ServiceVersion, Description: "Prices a pizza and its delivery",
	// Price waits for the couriers, so one slow courier must not hold up the next guest's price.
	Subscriptions: []laravelnats.Subscription{laravelnats.Reply(SubjectQuote, Price).Concurrency(4)},
}

// Services are what nats:listen handles. Each process can run some of them
// with --service.
var Services = []laravelnats.Service{StoreService, PricingService}

// queueReceipt turns a stored OrderPlaced into a job. A message that
// arrives twice dispatches a job with the same deduplication ID, which the
// queue's stream drops. The job keeps the event's stream sequence and the
// delivery that queued it.
func queueReceipt(ctx context.Context, e OrderPlaced) error {
	job := PrintReceipt{OrderID: e.OrderID}
	if msg, ok := laravelnats.MessageFrom(ctx); ok && msg.Metadata != nil {
		job.EventSeq, job.Delivery = msg.Metadata.Sequence.Stream, msg.Metadata.NumDelivered
	}
	_, err := queue.DeduplicationID(fmt.Sprintf("receipt-%d", e.OrderID)).Dispatch(ctx, job)
	return err
}

// PrintReceipt prints the order's receipt once.
type PrintReceipt struct {
	OrderID  int64  `json:"order_id"`
	EventSeq uint64 `json:"event_seq,omitempty"`
	Delivery uint64 `json:"delivery,omitempty"`
}

func (PrintReceipt) JobName() string { return "pizza.print-receipt" }

func (PrintReceipt) JobOptions() queue.Options {
	return queue.Options{Tries: 3, Backoff: []time.Duration{time.Second, 5 * time.Second}}
}

func (j PrintReceipt) Handle(ctx context.Context) error {
	o, err := model.Find[models.Order](ctx, j.OrderID)
	if db.IsNotFound(err) {
		return nil
	}
	if err != nil || o.ReceiptText != nil {
		return err
	}
	amount := func(cents int64) string { return fmt.Sprintf("$%d.%02d", cents/100, cents%100) }
	text := fmt.Sprintf("1 × %s   %s\nBusy kitchen surcharge   %s\nDelivery   %s\n\nTotal   %s", o.PizzaName, amount(o.PizzaCents), amount(o.SurchargeCents), amount(o.DeliveryCents), amount(o.Cents))
	_, err = db.Table("orders").WhereEq("id", j.OrderID).WhereNull("receipt_text").Update(ctx, db.Values{
		"receipt_at": date.Now(ctx), "receipt_text": text, "receipt_event_seq": j.EventSeq, "receipt_delivery": j.Delivery,
	})
	return err
}

const (
	statsKey    = "stats.totals"
	tillKey     = "till.totals.v2"
	retryWindow = 15 * time.Minute
)

type deliveries struct {
	Count, Seconds int64
	Couriers       map[string]CourierTotals `json:"couriers,omitempty"`
}

// CourierTotals are a courier's delivered orders, what it charged the
// store, and what the guests paid for those deliveries.
type CourierTotals struct {
	Deliveries   int64 `json:"deliveries"`
	CourierCents int64 `json:"courier_cents"`
	GuestCents   int64 `json:"guest_cents"`
}

func countDelivery(ctx context.Context, e OrderDelivered) error {
	return countOnce(ctx, statsKey, e.OrderID, func(d *deliveries) {
		d.Count++
		d.Seconds += int64(e.Seconds)
		if e.Courier == "" {
			return
		}
		// The old tally shares this map, and CompareAndSwap needs it intact.
		d.Couriers = maps.Clone(d.Couriers)
		if d.Couriers == nil {
			d.Couriers = make(map[string]CourierTotals)
		}
		t := d.Couriers[e.Courier]
		t.Deliveries++
		t.CourierCents += e.CourierCents
		t.GuestCents += e.GuestCents
		d.Couriers[e.Courier] = t
	})
}

// CountRefusal is a Laravel listener. The store's Event subscription
// dispatches each refusal that arrives from NATS to it.
func CountRefusal(ctx context.Context, e CourierRefused) error {
	_, err := cache.IncrementOrAdd(ctx, turnedDownKey(e.Courier), 1, 24*time.Hour)
	return err
}

func turnedDownKey(courier string) string { return "turned-down." + courier }

// CourierStats are each courier's totals from the delivery events, and how
// many orders each turned away since the store opened.
func CourierStats(ctx context.Context) (map[string]CourierTotals, map[string]int64, error) {
	v, _, err := cache.Get[tally[deliveries]](ctx, statsKey)
	if err != nil {
		return nil, nil, err
	}
	keys := make([]string, len(Couriers))
	for i, c := range Couriers {
		keys[i] = turnedDownKey(c.Slug)
	}
	counts, err := cache.Many[int64](ctx, keys...)
	if err != nil {
		return nil, nil, err
	}
	turned := make(map[string]int64, len(Couriers))
	for _, c := range Couriers {
		turned[c.Slug] = counts[turnedDownKey(c.Slug)]
	}
	return v.Totals.Couriers, turned, nil
}

// Stats are the delivered count and the average delivery time.
func Stats(ctx context.Context) (int64, time.Duration, error) {
	v, _, err := cache.Get[tally[deliveries]](ctx, statsKey)
	d := v.Totals
	if err != nil || d.Count == 0 {
		return 0, 0, err
	}
	return d.Count, time.Duration(d.Seconds/d.Count) * time.Second, nil
}

// Till is the money the store has taken today. Balance is what guests can
// still spend on upgrades.
type Till struct {
	Orders, Pizzas, Surcharges, Delivery, Balance int64
}

func (t Till) Total() int64 { return t.Pizzas + t.Surcharges + t.Delivery }

func ring(ctx context.Context, e OrderPlaced) error {
	return countOnce(ctx, tillKey, e.OrderID, func(t *Till) {
		t.Orders++
		t.Pizzas += e.Quote.Pizza
		t.Surcharges += e.Surcharge
		t.Delivery += e.Delivery
		t.Balance = min(t.Balance+e.Quote.Pizza+e.Surcharge+e.Delivery, TillMax)
	})
}

// TillTotals reads the till.
func TillTotals(ctx context.Context) (Till, error) {
	v, _, err := cache.Get[tally[Till]](ctx, tillKey)
	return v.Totals, err
}

// CompareAndSwap compares encoded bytes, so keep recent IDs in a stable order.
type tally[T any] struct {
	Totals T         `json:"totals"`
	Recent []counted `json:"recent"`
}

type counted struct {
	Order int64 `json:"order"`
	At    int64 `json:"at"`
}

// Commit the totals and the IDs together so retries within the window are harmless.
func countOnce[T any](ctx context.Context, key string, id int64, add func(*T)) error {
	for {
		old, found, err := cache.Get[tally[T]](ctx, key)
		if err != nil {
			return err
		}
		if slices.ContainsFunc(old.Recent, func(r counted) bool { return r.Order == id }) {
			return nil
		}
		now := date.Now(ctx).Unix()
		next := tally[T]{Totals: old.Totals, Recent: make([]counted, 0, len(old.Recent)+1)}
		for _, r := range old.Recent {
			if now-r.At < int64(retryWindow/time.Second) {
				next.Recent = append(next.Recent, r)
			}
		}
		next.Recent = append(next.Recent, counted{Order: id, At: now})
		add(&next.Totals)
		var swapped bool
		if found {
			swapped, err = cache.CompareAndSwap(ctx, key, old, next, 24*time.Hour)
		} else {
			swapped, err = cache.Add(ctx, key, next, 24*time.Hour)
		}
		if err != nil || swapped {
			return err
		}
	}
}

// logChange writes to the app's log. These are live messages, so it misses
// the changes made while it restarts. An audit trail needs a stored subject
// and a Durable subscription.
func logChange(ctx context.Context, e OrderChanged) error {
	slog.InfoContext(ctx, "order changed", "order_id", e.OrderID, "status", e.Status)
	return nil
}
