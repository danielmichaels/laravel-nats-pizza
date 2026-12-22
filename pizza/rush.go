package pizza

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"go.laravel.com/cache"
)

// Rush is a lunch or dinner rush: until Until, bots order about once every
// two seconds. Couriers' drivers fill up, so delivery prices climb on their
// own.
type Rush struct {
	Name  string    `json:"name"`
	Until time.Time `json:"until"`
}

const (
	// RushKey holds the rush in the cache for as long as it lasts.
	RushKey = "rush"
	// calmKey holds off the next rush until it expires.
	calmKey = "rush.calm"
	RushFor = 2 * time.Minute
	// A quiet store keeps about this many open orders.
	quietOpen = 6
	// Rush bots leave the last places in the kitchen to people.
	rushOpen = MaxOpen - 10
)

var rushNames = []string{"Lunch rush", "Dinner rush", "Late-night rush", "Game-night rush"}

// StartRush starts a rush when the calm after the last one has passed. The
// calm key's Add succeeds for one runner only, so two rushes never overlap.
// The calm lasts the rush plus two to five quiet minutes.
func StartRush(ctx context.Context) error {
	calm := RushFor + 2*time.Minute + rand.N(3*time.Minute)
	started, err := cache.Add(ctx, calmKey, true, calm)
	if err != nil || !started {
		return err
	}
	r := Rush{Name: rushNames[rand.IntN(len(rushNames))], Until: time.Now().Add(RushFor).Truncate(time.Second)}
	return cache.Put(ctx, RushKey, r, RushFor)
}

// CurrentRush is the rush that is on, or nil.
func CurrentRush(ctx context.Context) (*Rush, error) {
	r, found, err := cache.Get[Rush](ctx, RushKey)
	if err != nil || !found || !time.Now().Before(r.Until) {
		return nil, err
	}
	return &r, nil
}

// InRush reports whether a rush is on, for the scheduler's When.
func InRush(ctx context.Context) (bool, error) {
	r, err := CurrentRush(ctx)
	return r != nil, err
}

// RushOrder places a bot order on about half of the seconds of a rush,
// while the kitchen has room for people too.
func RushOrder(ctx context.Context) error {
	if rand.IntN(2) == 0 {
		return nil
	}
	open, err := Open(ctx)
	if err != nil || open >= rushOpen {
		return err
	}
	return botOrder(ctx)
}

// QuietOrder places a bot order when the store is quiet, so the board is
// never empty.
func QuietOrder(ctx context.Context) error {
	open, err := Open(ctx)
	if err != nil || open >= quietOpen {
		return err
	}
	return botOrder(ctx)
}

func botOrder(ctx context.Context) error {
	menu, err := Menu(ctx)
	if err != nil {
		return err
	}
	_, err = Place(ctx, &Guest{ID: BotID, Name: Name() + " (bot)"}, menu[rand.IntN(len(menu))])
	if errors.Is(err, ErrFull) {
		return nil
	}
	return err
}
