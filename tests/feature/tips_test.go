package feature_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.laravel.com/date"
	"go.laravel.com/model"
	"go.laravel.com/session"
	"go.laravel.com/web"
	"go.laravel.com/workflowtest"

	laravelnats "github.com/danielmichaels/laravel-nats"
	"github.com/danielmichaels/laravel-nats/natstest"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/tests"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

func TestTheTipDependsOnTheClaim(t *testing.T) {
	store := tests.New(t)
	ctx := store.Context()
	order := models.Order{GuestID: "customer", UpdatedAt: date.Now(ctx)}
	cook := &pizza.Guest{ID: "cook", Name: "Cheesy Basil"}
	tip := func(g *pizza.Guest) int64 {
		t.Helper()
		w, err := pizza.TippedWorker(ctx, g, order)
		if err != nil || w.Name != g.Name {
			t.Fatalf("worker %+v, %v", w, err)
		}
		return w.TipCents
	}
	store.TravelTo(order.UpdatedAt)
	for _, step := range []struct {
		wait time.Duration
		want int64
	}{{0, 300}, {15 * time.Second, 200}, {15 * time.Second, 100}, {time.Minute, 100}} {
		store.Travel(step.wait)
		if got := tip(cook); got != step.want {
			t.Errorf("after another %v the tip is %d, want %d", step.wait, got, step.want)
		}
	}
	if err := pizza.DeclareRush(ctx, "Lunch rush", time.Minute); err != nil {
		t.Fatal(err)
	}
	if got := tip(cook); got != 200 {
		t.Errorf("a late claim in a rush pays %d, want 200", got)
	}
	if got := tip(&pizza.Guest{ID: "customer", Name: "Saucy Chef"}); got != 0 {
		t.Errorf("a guest's own order pays %d, want nothing", got)
	}
}

func TestTheCrewIsPaidOnceForTheDeliveryAndTheRating(t *testing.T) {
	store := tests.New(t)
	ctx := store.Context()
	nats := natstest.New(t, store)
	// The tips subscriber runs, and one courier with a free driver.
	nats.Listen()
	order := models.Order{GuestID: "bot", Status: models.Waiting, PizzaName: "Margherita"}
	if err := model.Create(ctx, &order); err != nil {
		t.Fatal(err)
	}
	const cook, driver = "00000000000000aa", "00000000000000bb"
	run := workflowtest.Start(store, pizza.Deliver{OrderID: order.ID})
	run.Resume(pizza.KitchenToken(order.ID), pizza.Worker{Name: "Cheesy Basil", GuestID: cook, TipCents: 250}).AssertSleeping()
	store.Travel(pizza.BakeFor)
	run.Advance()
	run.Resume(pizza.DriverToken(order.ID), pizza.Worker{Name: "Cheesy Basil", GuestID: driver, TipCents: 400, Rush: true}).AssertSleeping()
	store.Travel(pizza.DriveFor)
	run.Advance()
	nats.AssertHandledAtLeast(pizza.SubjectTips, 1)
	check := func(when string, want ...pizza.Score) {
		t.Helper()
		got, err := pizza.Scores(ctx)
		if err != nil || len(got) != len(want) {
			t.Fatalf("%s: scores %+v, %v, want %+v", when, got, err, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("%s: place %d is %+v, want %+v", when, i+1, got[i], want[i])
			}
		}
	}
	check("delivered", pizza.Score{GuestID: driver, Name: "Cheesy Basil #2", Cents: 400}, pizza.Score{GuestID: cook, Name: "Cheesy Basil", Cents: 250})

	run.Resume(pizza.RatingToken(order.ID), 5)
	nats.AssertHandledAtLeast(pizza.SubjectTips, 2)
	after := []pizza.Score{{GuestID: driver, Name: "Cheesy Basil #2", Cents: 800}, {GuestID: cook, Name: "Cheesy Basil", Cents: 450}}
	check("rated", after...)

	// The stream drops a repeated message ID, so send the copy without one.
	repeated := pizza.TipsEarned{OrderID: order.ID, For: pizza.TipsForRating, Tips: []pizza.Tip{{Job: "cook", GuestID: cook, Name: "Cheesy Basil", Cents: 200}}}
	if err := laravelnats.PublishDurable(context.WithoutCancel(ctx), pizza.SubjectTips, repeated); err != nil {
		t.Fatal(err)
	}
	nats.AssertHandledAtLeast(pizza.SubjectTips, 3)
	check("repeated", after...)

	// The store page shares its board for a second, even between tests, so
	// render the leaderboard itself.
	r := web.NewRequest(httptest.NewRequest("GET", "/", nil))
	r.SetSession(session.New("", nil))
	r.Session().Put("guest_id", cook)
	r.Session().Put("guest_name", "Cheesy Basil")
	html, err := views.Fragment(r, views.Leaderboard(after))
	if err != nil || !strings.Contains(html, "Cheesy Basil #2") || !strings.Contains(html, "$8.00") || strings.Count(html, "you-badge") != 1 {
		t.Errorf("leaderboard %s, %v", html, err)
	}
	if strings.Contains(html, cook) || strings.Contains(html, driver) {
		t.Error("the leaderboard shows a guest ID")
	}
}
