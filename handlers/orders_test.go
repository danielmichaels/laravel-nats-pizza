package handlers_test

import (
	"net/url"
	"strconv"
	"testing"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/db"
	"go.laravel.com/laraveltest"
	"go.laravel.com/model"

	"github.com/danielmichaels/laravel-nats-pizza/bootstrap"
	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

func orderClient(t *testing.T) *laraveltest.Client {
	t.Helper()
	return laraveltest.New(t, bootstrap.Options(),
		laraveltest.Env(map[string]string{
			"DATABASE_URL":     "sqlite:database.sqlite",
			"CACHE_STORE":      "memory",
			"FEATURE_STORE":    "memory",
			"QUEUE_CONNECTION": "sync",
			"SESSION_DRIVER":   "memory",
			"NATS_OUTBOX":      "true",
		}),
		laraveltest.RefreshDatabase,
	)
}

func TestAGuestOrdersAndOneCookClaimsTheTicket(t *testing.T) {
	guest := orderClient(t)
	guest.From("/").Post("/order", url.Values{"pizza": {"margherita"}, "nonce": {"0123456789abcdef"}}).
		AssertRedirect("/").
		AssertSee("Your Margherita is on its way to the counter.")

	order, err := model.Query[models.Order]().First(guest.Context())
	if err != nil {
		t.Fatal(err)
	}
	if order.Pizza != "margherita" || order.Status != models.Waiting {
		t.Fatalf("placed %s with status %s, want a waiting margherita", order.Pizza, order.Status)
	}
	guest.Get("/").AssertSessionHas("guest_id", order.GuestID)

	id := strconv.FormatInt(order.ID, 10)
	guest.Get("/orders/" + strconv.FormatInt(order.ID+1, 10)).AssertNotFound()

	cook := guest.NewBrowser()
	cook.From("/").Post("/kitchen/"+id, nil).AssertSee("Ticket #" + id + " is yours.")
	guest.NewBrowser().From("/").Post("/kitchen/"+id, nil).AssertSee("Someone else took ticket #" + id + ".")

	guest.Refresh(&order)
	if order.Status != models.Baking || order.CookName == "" {
		t.Errorf("after the claims the order is %s for cook %q, want baking for the first cook", order.Status, order.CookName)
	}

	cook.From("/").Post("/orders/"+id+"/rating", url.Values{"rating": {"5"}}).AssertForbidden()
	guest.From("/").Post("/orders/"+id+"/rating", url.Values{"rating": {"9"}}).AssertSee("Pick one to five stars.")
}

func TestOrderFormAndWorkerRetriesCreateOneOrder(t *testing.T) {
	guest := orderClient(t)
	submit := func(nonce, want string) {
		t.Helper()
		guest.From("/").Post("/order", url.Values{"pizza": {"margherita"}, "nonce": {nonce}}).AssertSee(want)
	}
	submit("not-hex-at-all!!", "The page expired")
	guest.AssertDatabaseCount("orders", 0)
	const nonce = "0123456789abcdef"
	submit(nonce, "Your Margherita")
	submit(nonce, "already submitted")
	order, err := model.Query[models.Order]().First(guest.Context())
	if err != nil || order.FormID == nil {
		t.Fatalf("missing order form ID, err = %v", err)
	}
	guest.Attempt(pizza.PlaceOrder{FormID: *order.FormID, GuestID: order.GuestID, GuestName: order.GuestName, Pizza: order.Pizza}).AssertSucceeded()
	guest.AssertDatabaseCount("orders", 1)
	submit("1123456789abcdef", "Your Margherita")
	submit("2123456789abcdef", "Your Margherita")
	for range 2 {
		submit("3123456789abcdef", "Slow down")
	}
	guest.AssertDatabaseCount("orders", 3)
}

func TestReceiptKeepsTheOriginalAmountsForItsOwner(t *testing.T) {
	guest := orderClient(t)
	ctx := guest.Context()
	o := models.Order{GuestID: "owner-private", GuestName: "Saucy Chef", PizzaName: "Pepperoni", PizzaCents: 1350, SurchargeCents: 135, DeliveryCents: 290, Cents: 1775}
	if err := model.Create(ctx, &o); err != nil {
		t.Fatal(err)
	}
	path := "/orders/" + strconv.FormatInt(o.ID, 10) + "/receipt"
	guest.WithSession(map[string]any{"guest_id": o.GuestID, "guest_name": o.GuestName}).Get(path).AssertSee("not available yet").AssertDontSee("Print receipt")
	job := pizza.PrintReceipt{OrderID: o.ID, EventSeq: 12, Delivery: 2}
	guest.Attempt(job).AssertSucceeded()
	job.Delivery = 3
	guest.Refresh(&o)
	issued := o.ReceiptAt
	if err := model.Update(ctx, &o, db.Values{"pizza_name": "Changed", "cents": 999}); err != nil {
		t.Fatal(err)
	}
	guest.Travel(time.Hour)
	guest.Attempt(job).AssertSucceeded()
	guest.Refresh(&o)
	if issued == nil || o.ReceiptAt == nil || !issued.Equal(*o.ReceiptAt) {
		t.Fatal("retry changed the issue time")
	}
	guest.Get(path).AssertOK().AssertHeader("Cache-Control", "private, no-store").AssertSee("Pepperoni").AssertSee("$13.50").AssertSee("$1.35").AssertSee("$2.90").AssertSee("$17.75").AssertDontSee(o.GuestID).
		AssertSee("Printed from event #12 on delivery 2.")
	guest.NewBrowser().Get(path).AssertNotFound()
}

func TestLastSlotAndQueuedRejection(t *testing.T) {
	guest := orderClient(t)
	ctx := guest.Context()
	for range pizza.MaxOpen - 1 {
		if err := model.Create(ctx, &models.Order{Status: models.Waiting}); err != nil {
			t.Fatal(err)
		}
	}
	last := pizza.PlaceOrder{FormID: "last", GuestID: "one", GuestName: "First", Pizza: "margherita"}
	guest.Attempt(last).AssertSucceeded()
	guest.Attempt(last).AssertSucceeded()
	guest.Attempt(pizza.PlaceOrder{FormID: "late", GuestID: "two", GuestName: "Second", Pizza: "veggie"}).AssertSucceeded()
	guest.AssertDatabaseCount("orders", pizza.MaxOpen)
	for id, rejected := range map[string]bool{"one": false, "two": true} {
		got, _, err := cache.Get[bool](ctx, pizza.RejectionPrefix+id)
		if err != nil || got != rejected {
			t.Fatalf("guest %s: rejection=%v, want %v, err=%v", id, got, rejected, err)
		}
	}
}
