package feature_test

import (
	"context"
	"fmt"
	"net/url"
	"testing"

	"go.laravel.com/db"
	"go.laravel.com/model"

	laravelnats "github.com/danielmichaels/laravel-nats"
	"github.com/danielmichaels/laravel-nats/natstest"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/tests"
)

func TestAnOrderIsPricedByACourierAndPrintsItsReceipt(t *testing.T) {
	guest := tests.New(t)
	nats := natstest.New(t, guest)
	nats.Listen()

	guest.From("/").Post("/orders", url.Values{"pizza": {"margherita"}, "nonce": {"0123456789abcdef"}}).AssertRedirect("/")

	order, err := model.Query[models.Order]().First(guest.Context())
	if err != nil {
		t.Fatal(err)
	}
	nats.AssertPublished(pizza.SubjectPlaced, func(e pizza.OrderPlaced) bool {
		return e.OrderID == order.ID && e.Cents == order.Cents && e.Courier == "doortrash"
	})
	// The receipt printer and the till each handle the event.
	nats.AssertHandledAtLeast(pizza.SubjectPlaced, 2)
	guest.AssertDatabaseMissing("orders", db.Values{"receipt_event_seq": 0})
	if till, err := pizza.TillTotals(guest.Context()); err != nil || till.Orders != 1 || till.Total() != order.Cents {
		t.Errorf("till = %+v, %v, want one order of %d cents", till, err, order.Cents)
	}
}

func TestKitchenBooksTheNextCourierWhenTheCheapestFillsUp(t *testing.T) {
	kitchen := tests.New(t)
	nats := natstest.New(t, kitchen)
	for slug, cents := range map[string]int64{"doortrash": 300, "youber": 400, "postmeh": 500} {
		nats.Serve(
			laravelnats.Reply(pizza.SubjectCourierQuote, func(context.Context, pizza.CourierRequest) (pizza.CourierQuote, error) {
				return pizza.CourierQuote{Courier: slug, Cents: cents}, nil
			}).Queue(slug),
			laravelnats.Reply("pizza.couriers."+slug+".42.book", func(context.Context, pizza.CourierRequest) (pizza.Booking, error) {
				if slug == "doortrash" {
					return pizza.Booking{}, &laravelnats.ReplyError{Code: pizza.FleetFull, Description: "All drivers are out."}
				}
				return pizza.Booking{Courier: slug, Cents: cents}, nil
			}),
		)
	}

	booking, err := pizza.BookCheapest(kitchen.Context(), 42, 1)
	if err != nil || booking.Courier != "youber" || booking.Cents != 400 {
		t.Errorf("booked %+v, %v, want youber at 400 cents", booking, err)
	}
	nats.AssertPublished[pizza.CourierRequest]("pizza.couriers.doortrash.42.book")
	nats.AssertNotPublished[any]("pizza.couriers.postmeh.42.book")
}

func TestStoreCountsACouriersRefusalOnce(t *testing.T) {
	store := tests.New(t)
	nats := natstest.New(t, store)
	nats.Listen()

	fleet := pizza.Couriers[0].Fleet
	for order := range fleet + 1 {
		_, err := laravelnats.Request[pizza.Booking](store.Context(), fmt.Sprintf("pizza.couriers.doortrash.%d.book", order+1), pizza.CourierRequest{})
		if refused := err != nil; refused != (order == fleet) {
			t.Fatalf("booking %d of a fleet of %d: %v", order+1, fleet, err)
		}
	}
	nats.AssertHandled("pizza.couriers.doortrash.refused")
	if _, turned, err := pizza.CourierStats(store.Context()); err != nil || turned["doortrash"] != 1 || turned["youber"] != 0 {
		t.Errorf("refusals = %v, %v, want one for doortrash", turned, err)
	}
}
