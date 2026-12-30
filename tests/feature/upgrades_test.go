package feature_test

import (
	"context"
	"testing"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/model"
	"go.laravel.com/workflowtest"

	laravelnats "github.com/danielmichaels/laravel-nats"
	"github.com/danielmichaels/laravel-nats/natstest"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/tests"
)

func TestUpgradesSpeedUpTheOvenAndSendTheVanAtOnce(t *testing.T) {
	for name, test := range map[string]struct {
		upgrades []string
		bake     int64
		status   string
		driver   string
	}{
		"nothing bought": {nil, 20, models.Ready, ""},
		"both bought":    {[]string{pizza.HotOven, pizza.HiredVan}, 10, models.Delivering, pizza.VanDriver},
	} {
		t.Run(name, func(t *testing.T) {
			store := tests.New(t)
			ctx := store.Context()
			nats := natstest.New(t, store)
			for _, c := range pizza.Couriers {
				nats.Serve(laravelnats.Reply(pizza.SubjectCourierQuote, func(context.Context, pizza.CourierRequest) (pizza.CourierQuote, error) {
					return pizza.CourierQuote{}, &laravelnats.ReplyError{Code: pizza.NoDrivers, Description: "All drivers are out."}
				}).Queue(c.Slug))
			}
			for _, slug := range test.upgrades {
				if err := cache.Put(ctx, "upgrade."+slug, pizza.Purchase{Upgrade: slug, By: "Cheesy Basil", Until: time.Now().Add(time.Minute)}, time.Minute); err != nil {
					t.Fatal(err)
				}
			}
			order := models.Order{Status: models.Waiting, PizzaName: "Margherita"}
			if err := model.Create(ctx, &order); err != nil {
				t.Fatal(err)
			}
			run := workflowtest.Start(store, pizza.Deliver{OrderID: order.ID})
			run.Resume(pizza.KitchenToken(order.ID), pizza.Worker{Name: "Cook"}).AssertSleeping()
			store.Travel(time.Duration(test.bake) * time.Second)
			run.Advance()

			store.Refresh(&order)
			if order.BakeSeconds != test.bake || order.Status != test.status || order.DriverName != test.driver {
				t.Errorf("baked for %d seconds, then %s with driver %q, want %d, %s, %q", order.BakeSeconds, order.Status, order.DriverName, test.bake, test.status, test.driver)
			}
		})
	}
}
