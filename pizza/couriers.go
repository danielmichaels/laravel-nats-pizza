package pizza

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"go.laravel.com/cache"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

// Courier is a third-party delivery company with a fixed fleet. Each busy
// driver makes its next delivery dearer, so the cheapest courier changes as
// the fleets fill up.
type Courier struct {
	Slug, Name    string
	Fleet         int
	Base, PerBusy int64
	book          laravelnats.Pattern[OrderToken]
}

// OrderToken names the order in a courier's booking subject.
type OrderToken struct {
	Order int64 `nats:"order"`
}

func courier(slug, name string, fleet int, base, perBusy int64) Courier {
	return Courier{Slug: slug, Name: name, Fleet: fleet, Base: base, PerBusy: perBusy,
		book: laravelnats.MustPattern[OrderToken]("pizza.couriers." + slug + ".{order}.book")}
}

var Couriers = []Courier{
	courier("doortrash", "DoorTrash", 3, 300, 75),
	courier("youber", "Youber Eats", 5, 400, 25),
	courier("postmeh", "Postmeh", 8, 550, 10),
}

// OwnVan delivers when every courier stays full for CourierTries.
const OwnVan = "store"

func CourierName(slug string) string {
	for _, c := range Couriers {
		if c.Slug == slug {
			return c.Name
		}
	}
	if slug == OwnVan {
		return "Our own van"
	}
	return ""
}

const (
	SubjectCourierQuote = "pizza.couriers.quote"
	// CourierWithin bounds the quotes and the booking together.
	CourierWithin = 500 * time.Millisecond
	// CheckoutCourierWithin leaves pricing time to answer within QuoteWithin.
	CheckoutCourierWithin = 300 * time.Millisecond
	// CourierStall ends collection when no other courier answers this soon.
	CourierStall = 150 * time.Millisecond
	CourierTries = 12
	// FleetFull tells the kitchen to try the next courier.
	FleetFull    = "fleet_full"
	CourierRetry = 5 * time.Second
	// A driver whose release is lost comes back after DriverFor.
	DriverFor = 5 * time.Minute
)

// CourierRequest asks a courier to price or book a delivery to a house.
type CourierRequest struct {
	House int `json:"house"`
}

// CourierQuote is a courier's price. Busy counts its drivers out on other
// orders.
type CourierQuote struct {
	Courier string `json:"courier"`
	Cents   int64  `json:"cents"`
	Busy    int    `json:"busy"`
	Fleet   int    `json:"fleet"`
}

// Booking is a driver that a courier holds for an order until delivery.
type Booking struct {
	Courier string `json:"courier"`
	Slot    int    `json:"slot"`
	Cents   int64  `json:"cents"`
	Busy    int    `json:"busy"`
	Fleet   int    `json:"fleet"`
}

// CourierServices run apart from the store, as nats:listen --service=<slug>.
// Each courier answers quotes in its own queue group, so one request gets
// one quote from each courier however many processes run it.
func CourierServices() []laravelnats.Service {
	services := make([]laravelnats.Service, 0, len(Couriers))
	for _, c := range Couriers {
		services = append(services, laravelnats.Service{
			Name: c.Slug, Version: ServiceVersion, Description: c.Name + " delivery quotes and bookings",
			Metadata: map[string]string{"fleet": strconv.Itoa(c.Fleet)},
			Subscriptions: []laravelnats.Subscription{
				laravelnats.Reply(SubjectCourierQuote, c.quote).Queue(c.Slug),
				laravelnats.Reply(c.book.String(), c.booking),
				laravelnats.Subscribe(SubjectDelivered, c.release).Durable(c.Slug),
			},
		})
	}
	return services
}

func (c Courier) price(busy, house int) int64 {
	return c.Base + c.PerBusy*int64(busy) + DeliveryFee(house) - 250
}

func (c Courier) driver(slot int) string { return fmt.Sprintf("couriers.%s.driver.%d", c.Slug, slot) }

func (c Courier) turnedDownKey() string { return "turned-down." + c.Slug }

// turnDown counts an order the courier refused. A failed count must not
// turn the refusal into an error reply.
func (c Courier) turnDown(ctx context.Context) {
	if _, err := cache.IncrementOrAdd(ctx, c.turnedDownKey(), 1, 24*time.Hour); err != nil {
		slog.WarnContext(ctx, "a courier refusal was not counted", "courier", c.Slug, "error", err)
	}
}

func (c Courier) bookingKey(order int64) string {
	return fmt.Sprintf("couriers.%s.booked.%d", c.Slug, order)
}

func (c Courier) busy(ctx context.Context) (int, error) {
	n := 0
	for slot := range c.Fleet {
		held, err := cache.RestoreLock(c.driver(slot), "").IsLocked(ctx)
		if err != nil {
			return 0, err
		}
		if held {
			n++
		}
	}
	return n, nil
}

func (c Courier) quote(ctx context.Context, req CourierRequest) (CourierQuote, error) {
	busy, err := c.busy(ctx)
	if err != nil {
		return CourierQuote{}, err
	}
	if busy >= c.Fleet {
		c.turnDown(ctx)
		return CourierQuote{}, &laravelnats.ReplyError{Code: "no_drivers", Description: fmt.Sprintf("All %d %s drivers are out.", c.Fleet, c.Name)}
	}
	return CourierQuote{Courier: c.Slug, Cents: c.price(busy, req.House), Busy: busy, Fleet: c.Fleet}, nil
}

func (c Courier) booking(ctx context.Context, req CourierRequest) (Booking, error) {
	token, err := c.book.Params(ctx)
	if err != nil {
		return Booking{}, err
	}
	return c.reserve(ctx, token.Order, req.House)
}

// reserve holds one free driver for the order. A repeated booking for the
// same order returns the first one, so a retried step takes no second driver.
func (c Courier) reserve(ctx context.Context, order int64, house int) (Booking, error) {
	key := c.bookingKey(order)
	if b, found, err := cache.Get[Booking](ctx, key); err != nil || found {
		return b, err
	}
	busy, err := c.busy(ctx)
	if err != nil {
		return Booking{}, err
	}
	for slot := range c.Fleet {
		lock := cache.Lock(c.driver(slot), DriverFor)
		got, err := lock.Acquire(ctx)
		if err != nil {
			return Booking{}, err
		}
		if !got {
			continue
		}
		b := Booking{Courier: c.Slug, Slot: slot, Cents: c.price(busy, house), Busy: min(busy+1, c.Fleet), Fleet: c.Fleet}
		added, err := cache.Add(ctx, key, b, DriverFor)
		if err == nil && added {
			return b, nil
		}
		_, releaseErr := lock.Release(ctx)
		if err = errors.Join(err, releaseErr); err != nil {
			return Booking{}, err
		}
		b, _, err = cache.Get[Booking](ctx, key)
		return b, err
	}
	c.turnDown(ctx)
	return Booking{}, &laravelnats.ReplyError{Code: FleetFull, Description: fmt.Sprintf("%s filled up. Try another courier.", c.Name)}
}

// release frees the order's driver once. Only the booking's owner deletes
// the lock, and the booking goes with it, so a repeated event does nothing.
func (c Courier) release(ctx context.Context, e OrderDelivered) error {
	if e.Courier != c.Slug {
		return nil
	}
	key := c.bookingKey(e.OrderID)
	b, found, err := cache.Get[Booking](ctx, key)
	if err != nil || !found {
		return err
	}
	if err := cache.RestoreLock(c.driver(b.Slot), "").ForceRelease(ctx); err != nil {
		return err
	}
	return cache.Forget(ctx, key)
}

// CourierQuotes asks every courier at once and returns their prices,
// cheapest first. A full courier answers no_drivers and adds no price, so
// an empty list means that every courier that answered is full.
func CourierQuotes(ctx context.Context, house int) ([]CourierQuote, error) {
	replies, err := laravelnats.RequestMany[CourierQuote](ctx, SubjectCourierQuote, CourierRequest{House: house},
		laravelnats.MaxReplies(len(Couriers)), laravelnats.Stall(CourierStall))
	if err != nil {
		return nil, err
	}
	var quotes []CourierQuote
	for r, err := range replies {
		if err == nil && CourierName(r.Value.Courier) != "" {
			quotes = append(quotes, r.Value)
		}
	}
	slices.SortFunc(quotes, func(a, b CourierQuote) int {
		return cmp.Or(cmp.Compare(a.Cents, b.Cents), cmp.Compare(a.Courier, b.Courier))
	})
	return quotes, nil
}

// BookCheapest asks every courier for a quote at once and books the
// cheapest. A courier that fills up between its quote and the booking says
// fleet_full, and the next cheapest gets the booking. A zero Booking means
// that every courier is full.
func BookCheapest(ctx context.Context, order int64, house int) (Booking, error) {
	ctx, cancel := context.WithTimeout(ctx, CourierWithin)
	defer cancel()
	quotes, err := CourierQuotes(ctx, house)
	if err != nil {
		return Booking{}, err
	}
	for _, q := range quotes {
		c := Couriers[slices.IndexFunc(Couriers, func(c Courier) bool { return c.Slug == q.Courier })]
		subject, err := c.book.Build(OrderToken{Order: order})
		if err != nil {
			return Booking{}, err
		}
		reply, err := laravelnats.Request[Booking](ctx, subject, CourierRequest{House: house})
		var refused *laravelnats.ServiceError
		if errors.As(err, &refused) && refused.Code == FleetFull {
			continue
		}
		// After a timeout the courier may have booked a driver, so don't
		// book another courier. The next try asks again.
		if err != nil {
			return Booking{}, err
		}
		return reply.Value, nil
	}
	return Booking{}, nil
}
