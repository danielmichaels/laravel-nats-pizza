package feature_test

import (
	"net/url"
	"strings"
	"testing"
	"time"

	"go.laravel.com/model"

	"github.com/danielmichaels/laravel-nats-pizza/demo"
	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/tests"
)

func TestABotCooksOnlyAfterPeopleHadTheirChance(t *testing.T) {
	guest := tests.New(t)
	guest.Post("/orders", url.Values{"pizza": {"margherita"}, "nonce": {"0123456789abcdef"}})
	order, err := model.Query[models.Order]().First(guest.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		wait   time.Duration
		status string
	}{{demo.BotAfter - 5*time.Second, models.Waiting}, {5 * time.Second, models.Baking}} {
		guest.Travel(step.wait)
		if err := demo.SendBots(guest.Context()); err != nil {
			t.Fatal(err)
		}
		guest.Refresh(&order)
		if order.Status != step.status {
			t.Fatalf("after another %v the order is %s, want %s", step.wait, order.Status, step.status)
		}
	}
	if !strings.HasSuffix(order.CookName, "(bot)") {
		t.Errorf("cook %q is not a bot", order.CookName)
	}
}
