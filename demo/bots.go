package demo

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/date"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

const (
	// BotAfter is how long an order waits for a person to cook or drive it.
	BotAfter = 30 * time.Second
	// A quiet store keeps about this many open orders.
	quietOpen = 6
	// Rush bots leave the last places in the kitchen to people.
	rushOpen = pizza.MaxOpen - 10
	rushFor  = 2 * time.Minute
	// calmKey holds off the next rush until it expires.
	calmKey = "rush.calm"
)

var rushNames = []string{"Lunch rush", "Dinner rush", "Late-night rush", "Game-night rush"}

// SendBots cooks and drives the orders that nobody took within BotAfter. A
// bot claims an order as a person does, so the store can't tell them apart.
func SendBots(ctx context.Context) error {
	orders, err := pizza.OpenOrders().WhereIn("status", []string{models.Waiting, models.Ready}).
		Where("updated_at", "<=", date.Now(ctx).Add(-BotAfter)).Get(ctx)
	if err != nil {
		return err
	}
	var failed error
	for _, o := range orders {
		token, label := pizza.KitchenToken(o.ID), "bot"
		switch {
		case o.Status == models.Ready && o.Courier == "":
			continue
		case o.Status == models.Ready && o.Courier == pizza.OwnVan:
			token, label = pizza.DriverToken(o.ID), "van bot"
		case o.Status == models.Ready:
			token, label = pizza.DriverToken(o.ID), pizza.CourierName(o.Courier)+" bot"
		}
		_, err := pizza.Claim(ctx, token, pizza.Name()+" ("+label+")")
		failed = errors.Join(failed, err)
	}
	return failed
}

// StartRush starts a rush when the calm after the last one has passed. The
// calm key's Add succeeds for one runner only, so two rushes never overlap.
// The calm lasts the rush plus two to five quiet minutes.
func StartRush(ctx context.Context) error {
	// A guest can buy a rush, and a new one would replace it.
	if on, err := InRush(ctx); err != nil || on {
		return err
	}
	calm := rushFor + 2*time.Minute + rand.N(3*time.Minute)
	started, err := cache.Add(ctx, calmKey, true, calm)
	if err != nil || !started {
		return err
	}
	return pizza.DeclareRush(ctx, rushNames[rand.IntN(len(rushNames))], rushFor)
}

// InRush reports whether a rush is on, for the scheduler's When.
func InRush(ctx context.Context) (bool, error) {
	r, err := pizza.CurrentRush(ctx)
	return r != nil, err
}

// RushOrder places a bot order on about half of the seconds of a rush,
// while the kitchen has room for people too.
func RushOrder(ctx context.Context) error {
	if rand.IntN(2) == 0 {
		return nil
	}
	open, err := pizza.Open(ctx)
	if err != nil || open >= rushOpen {
		return err
	}
	return botOrder(ctx)
}

// QuietOrder places a bot order when the store is quiet, so the board is
// never empty.
func QuietOrder(ctx context.Context) error {
	open, err := pizza.Open(ctx)
	if err != nil || open >= quietOpen {
		return err
	}
	return botOrder(ctx)
}

func botOrder(ctx context.Context) error {
	menu, err := pizza.Menu(ctx)
	if err != nil {
		return err
	}
	_, err = pizza.Place(ctx, &pizza.Guest{ID: "bot", Name: pizza.Name() + " (bot)"}, menu[rand.IntN(len(menu))])
	if errors.Is(err, pizza.ErrFull) {
		return nil
	}
	return err
}
