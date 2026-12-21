package pizza

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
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

// Subscriptions are what nats:listen handles.
var Subscriptions = []laravelnats.Subscription{
	laravelnats.Subscribe(SubjectPlaced, queueReceipt).Durable("receipts"),
	laravelnats.Subscribe(SubjectDelivered, countDelivery).Durable("stats").ReplayAll(),
	laravelnats.Subscribe(SubjectPlaced, ring).Durable("till").ReplayAll(),
	laravelnats.Subscribe(SubjectChanged, audit).Queue("audit").Concurrency(4),
	laravelnats.Reply(SubjectQuote, Price),
}

// The receipt printer jams on the first delivery of about one order in
// JamOneIn, at random, so JetStream delivers the event again.
const JamOneIn = 5

var ErrPrinterJam = errors.New("the receipt printer jammed")

// queueReceipt turns a stored OrderPlaced into a job. A message that
// arrives twice dispatches a job with the same deduplication ID, which the
// queue's stream drops. The job keeps the event's stream sequence and the
// delivery that queued it.
func queueReceipt(ctx context.Context, e OrderPlaced) error {
	job := PrintReceipt{OrderID: e.OrderID}
	if msg, ok := laravelnats.MessageFrom(ctx); ok && msg.Metadata != nil {
		job.EventSeq, job.Delivery = msg.Metadata.Sequence.Stream, msg.Metadata.NumDelivered
	}
	if job.Delivery == 1 && rand.IntN(JamOneIn) == 0 {
		return ErrPrinterJam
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
}

func countDelivery(ctx context.Context, e OrderDelivered) error {
	return countOnce(ctx, statsKey, e.OrderID, func(d *deliveries) {
		d.Count++
		d.Seconds += int64(e.Seconds)
	})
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

// Till is the money the store has taken today.
type Till struct {
	Orders, Pizzas, Surcharges, Delivery int64
}

func (t Till) Total() int64 { return t.Pizzas + t.Surcharges + t.Delivery }

func ring(ctx context.Context, e OrderPlaced) error {
	return countOnce(ctx, tillKey, e.OrderID, func(t *Till) {
		t.Orders++
		t.Pizzas += e.Quote.Pizza
		t.Surcharges += e.Surcharge
		t.Delivery += e.Delivery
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

func audit(ctx context.Context, e OrderChanged) error {
	slog.InfoContext(ctx, "order changed", "order_id", e.OrderID, "status", e.Status)
	return nil
}
