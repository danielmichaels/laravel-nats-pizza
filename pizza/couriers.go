package pizza

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

// Courier is a delivery company that the store books. Fleet is how many of
// its drivers work for the store.
type Courier struct {
	Slug, Name string
	Fleet      int
}

// Couriers are other companies. The store shares only subjects and JSON with
// them, so a courier can run anywhere and in any language.
var Couriers = []Courier{
	{Slug: "doortrash", Name: "DoorTrash", Fleet: 3},
	{Slug: "youber", Name: "Youber Eats", Fleet: 5},
	{Slug: "postmeh", Name: "Postmeh", Fleet: 8},
}

// CourierBooking names the courier and the order in a booking's subject.
type CourierBooking struct {
	Courier string `nats:"courier"`
	Order   int64  `nats:"order"`
}

var courierBooking = laravelnats.MustPattern[CourierBooking]("pizza.couriers.{courier}.{order}.book")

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
	// NoDrivers is a full courier's answer to a quote request.
	NoDrivers = "no_drivers"
	// FleetFull tells the kitchen to try the next courier.
	FleetFull    = "fleet_full"
	CourierRetry = 5 * time.Second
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

// CourierQuotes asks every courier at once and returns their prices,
// cheapest first. A full courier answers no_drivers and adds no price, so
// an empty list means that no courier has a free driver to offer. Any other
// failure is logged, and the other couriers' prices still count.
func CourierQuotes(ctx context.Context, house int) ([]CourierQuote, error) {
	replies, err := laravelnats.RequestMany[CourierQuote](ctx, SubjectCourierQuote, CourierRequest{House: house},
		laravelnats.MaxReplies(len(Couriers)), laravelnats.Stall(CourierStall))
	if err != nil {
		return nil, err
	}
	var quotes []CourierQuote
	for r, err := range replies {
		var refused *laravelnats.ServiceError
		switch {
		case errors.As(err, &refused) && refused.Code == NoDrivers:
		case err != nil:
			slog.WarnContext(ctx, "a courier quote failed", "error", err)
		case CourierName(r.Value.Courier) != "":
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
		subject, err := courierBooking.Build(CourierBooking{Courier: q.Courier, Order: order})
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
