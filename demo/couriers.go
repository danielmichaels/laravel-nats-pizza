package demo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"go.laravel.com/cache"

	laravelnats "github.com/danielmichaels/laravel-nats"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

// A driver whose release is lost comes back after driverFor.
const driverFor = 5 * time.Minute

// courier plays one of the store's delivery companies. Each busy driver makes
// its next delivery dearer, so the cheapest courier changes as the fleets
// fill up.
type courier struct {
	pizza.Courier
	base, perBusy int64
	book          laravelnats.Pattern[orderToken]
}

// orderToken names the order in a courier's booking subject.
type orderToken struct {
	Order int64 `nats:"order"`
}

var couriers = func() []courier {
	prices := map[string][2]int64{"doortrash": {300, 75}, "youber": {400, 25}, "postmeh": {550, 10}}
	all := make([]courier, len(pizza.Couriers))
	for i, c := range pizza.Couriers {
		all[i] = courier{Courier: c, base: prices[c.Slug][0], perBusy: prices[c.Slug][1],
			book: laravelnats.MustPattern[orderToken]("pizza.couriers." + c.Slug + ".{order}.book")}
	}
	return all
}()

// hold is what a courier remembers about a booking. Owner is the token of
// the driver's lock, so release can't free a driver that has moved on to
// another order.
type hold struct {
	pizza.Booking
	Owner string `json:"owner"`
}

// CourierServices run apart from the store, as nats:listen --service=<slug>.
// Each courier answers quotes in its own queue group, so one request gets
// one quote from each courier however many processes run it. In one shared
// group, only one courier would answer each request.
func CourierServices() []laravelnats.Service {
	services := make([]laravelnats.Service, 0, len(couriers))
	for _, c := range couriers {
		services = append(services, laravelnats.Service{
			Name: c.Slug, Version: pizza.ServiceVersion, Description: c.Name + " delivery quotes and bookings",
			Metadata: map[string]string{"fleet": strconv.Itoa(c.Fleet)},
			Subscriptions: []laravelnats.Subscription{
				laravelnats.Reply(pizza.SubjectCourierQuote, c.quote).Queue(c.Slug),
				laravelnats.Reply(c.book.String(), c.booking),
				laravelnats.Subscribe(pizza.SubjectDelivered, c.release).Durable(c.Slug),
			},
		})
	}
	return services
}

func (c courier) price(busy, house int) int64 {
	return c.base + c.perBusy*int64(busy) + pizza.DeliveryFee(house) - 250
}

func (c courier) driver(slot int) string { return fmt.Sprintf("couriers.%s.driver.%d", c.Slug, slot) }

// turnDown tells the store that the courier refused an order. A failed
// publish must not turn the refusal into an error reply.
func (c courier) turnDown(ctx context.Context) {
	if err := laravelnats.Publish(ctx, pizza.SubjectRefused, pizza.CourierRefused{Courier: c.Slug}); err != nil {
		slog.WarnContext(ctx, "a courier refusal was not published", "courier", c.Slug, "error", err)
	}
}

func (c courier) bookingKey(order int64) string {
	return fmt.Sprintf("couriers.%s.booked.%d", c.Slug, order)
}

func (c courier) busy(ctx context.Context) (int, error) {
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

func (c courier) quote(ctx context.Context, req pizza.CourierRequest) (pizza.CourierQuote, error) {
	busy, err := c.busy(ctx)
	if err != nil {
		return pizza.CourierQuote{}, err
	}
	if busy >= c.Fleet {
		c.turnDown(ctx)
		return pizza.CourierQuote{}, &laravelnats.ReplyError{Code: pizza.NoDrivers, Description: fmt.Sprintf("All %d %s drivers are out.", c.Fleet, c.Name)}
	}
	return pizza.CourierQuote{Courier: c.Slug, Cents: c.price(busy, req.House), Busy: busy, Fleet: c.Fleet}, nil
}

func (c courier) booking(ctx context.Context, req pizza.CourierRequest) (pizza.Booking, error) {
	token, err := c.book.Params(ctx)
	if err != nil {
		return pizza.Booking{}, err
	}
	return c.reserve(ctx, token.Order, req.House)
}

// reserve holds one free driver for the order. A repeated booking for the
// same order returns the first one, so a retried step takes no second driver.
func (c courier) reserve(ctx context.Context, order int64, house int) (pizza.Booking, error) {
	key := c.bookingKey(order)
	if h, found, err := cache.Get[hold](ctx, key); err != nil || found {
		return h.Booking, err
	}
	busy, err := c.busy(ctx)
	if err != nil {
		return pizza.Booking{}, err
	}
	for slot := range c.Fleet {
		lock := cache.Lock(c.driver(slot), driverFor)
		got, err := lock.Acquire(ctx)
		if err != nil {
			return pizza.Booking{}, err
		}
		if !got {
			continue
		}
		b := pizza.Booking{Courier: c.Slug, Slot: slot, Cents: c.price(busy, house), Busy: min(busy+1, c.Fleet), Fleet: c.Fleet}
		added, err := cache.Add(ctx, key, hold{Booking: b, Owner: lock.Owner()}, driverFor)
		if err == nil && added {
			return b, nil
		}
		_, releaseErr := lock.Release(ctx)
		if err = errors.Join(err, releaseErr); err != nil {
			return pizza.Booking{}, err
		}
		h, _, err := cache.Get[hold](ctx, key)
		return h.Booking, err
	}
	c.turnDown(ctx)
	return pizza.Booking{}, &laravelnats.ReplyError{Code: pizza.FleetFull, Description: fmt.Sprintf("%s filled up. Try another courier.", c.Name)}
}

// release frees the order's driver. JetStream can deliver the event again,
// and the lock's owner token then leaves the driver's next order alone.
func (c courier) release(ctx context.Context, e pizza.OrderDelivered) error {
	if e.Courier != c.Slug {
		return nil
	}
	key := c.bookingKey(e.OrderID)
	h, found, err := cache.Get[hold](ctx, key)
	if err != nil || !found {
		return err
	}
	if _, err := cache.RestoreLock(c.driver(h.Slot), h.Owner).Release(ctx); err != nil {
		return err
	}
	return cache.Forget(ctx, key)
}
