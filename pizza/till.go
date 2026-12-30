package pizza

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/date"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

const (
	// TillMax stops the till from filling up while nobody is around, or the
	// next visitor could buy everything at once.
	TillMax = 3000_00
	// BuyEvery is how long a guest waits between purchases.
	BuyEvery = time.Minute
	// HotBakeFor replaces BakeFor while the hotter oven runs.
	HotBakeFor = 10 * time.Second
	// VanDriver drives the van at once while the store pays for a driver.
	VanDriver = "Hired van driver"
)

const (
	HotOven   = "hot-oven"
	HiredVan  = "van-driver"
	FlashSale = "flash-sale"
)

// Upgrade is something that any guest can buy with the money in the till. It
// changes the store for everyone until it wears off.
type Upgrade struct {
	Slug, Name, Effect string
	Cents              int64
	Lasts              time.Duration
}

// A flash sale costs more than its orders bring in, so it can't pay for the
// next one.
var Upgrades = []Upgrade{
	{Slug: HotOven, Name: "Hotter oven", Effect: "New pizzas bake in 10 seconds, not 20.", Cents: 500_00, Lasts: 3 * time.Minute},
	{Slug: HiredVan, Name: "Van driver", Effect: "When every courier is full, our van leaves at once.", Cents: 1000_00, Lasts: 5 * time.Minute},
	{Slug: FlashSale, Name: "Flash sale", Effect: "A rush starts now and orders pour in.", Cents: 2000_00, Lasts: 2 * time.Minute},
}

// What names the upgrade in a sentence, such as "a hotter oven".
func (u Upgrade) What() string { return "a " + strings.ToLower(u.Name) }

func FindUpgrade(slug string) (Upgrade, bool) {
	i := slices.IndexFunc(Upgrades, func(u Upgrade) bool { return u.Slug == slug })
	if i < 0 {
		return Upgrade{}, false
	}
	return Upgrades[i], true
}

// Purchase is an upgrade that is running. Its cache key expires when the
// upgrade wears off, so nothing has to switch it off.
type Purchase struct {
	Upgrade string    `json:"upgrade"`
	By      string    `json:"by"`
	Until   time.Time `json:"until"`
}

var (
	ErrRunning = errors.New("the upgrade is already running")
	ErrShort   = errors.New("the till can't pay for the upgrade")
	ErrTooSoon = errors.New("the guest bought an upgrade less than a minute ago")
)

func upgradeKey(slug string) string { return "upgrade." + slug }

// Running are the upgrades that are on now, by slug.
func Running(ctx context.Context) (map[string]Purchase, error) {
	keys := make([]string, len(Upgrades))
	for i, u := range Upgrades {
		keys[i] = upgradeKey(u.Slug)
	}
	found, err := cache.Many[Purchase](ctx, keys...)
	if err != nil {
		return nil, err
	}
	running := make(map[string]Purchase, len(found))
	for _, p := range found {
		running[p.Upgrade] = p
	}
	return running, nil
}

func isRunning(ctx context.Context, slug string) (bool, error) {
	_, found, err := cache.Get[Purchase](ctx, upgradeKey(slug))
	return found, err
}

// Buy pays for the upgrade from the till and starts it. Two guests can press
// Buy at the same moment. The upgrade's key goes in with Add, so only one of
// them starts it, and spend takes the money only while there is enough.
func Buy(ctx context.Context, g *Guest, u Upgrade) error {
	// A guest who leaves halfway must not keep an upgrade that nobody paid for.
	ctx = context.WithoutCancel(ctx)
	if u.Slug == FlashSale {
		if rush, err := CurrentRush(ctx); err != nil {
			return err
		} else if rush != nil {
			return ErrRunning
		}
	}
	boughtKey := "bought." + g.ID
	first, err := cache.Add(ctx, boughtKey, true, BuyEvery)
	if err != nil {
		return err
	}
	if !first {
		return ErrTooSoon
	}
	p := Purchase{Upgrade: u.Slug, By: g.Name, Until: date.Now(ctx).Add(u.Lasts)}
	started, err := cache.Add(ctx, upgradeKey(u.Slug), p, u.Lasts)
	if err != nil {
		return err
	}
	if !started {
		return errors.Join(ErrRunning, cache.Forget(ctx, boughtKey))
	}
	if err := spend(ctx, u.Cents); err != nil {
		return errors.Join(err, cache.Forget(ctx, upgradeKey(u.Slug)), cache.Forget(ctx, boughtKey))
	}
	if u.Slug == FlashSale {
		if err := DeclareRush(ctx, u.Name, u.Lasts); err != nil {
			return err
		}
	}
	// The upgrade is on, so a lost announcement must not look like a failure.
	if err := laravelnats.Publish(ctx, SubjectSpent, p); err != nil {
		slog.WarnContext(ctx, "a purchase was not announced", "upgrade", u.Slug, "error", err)
	}
	return nil
}

// spend takes the money out of the till. If an order or another guest
// changes the till first, the swap fails and spend looks at the new balance.
func spend(ctx context.Context, cents int64) error {
	for {
		old, found, err := cache.Get[tally[Till]](ctx, tillKey)
		if err != nil {
			return err
		}
		if !found || old.Totals.Balance < cents {
			return ErrShort
		}
		next := old
		next.Totals.Balance -= cents
		swapped, err := cache.CompareAndSwap(ctx, tillKey, old, next, 24*time.Hour)
		if err != nil || swapped {
			return err
		}
	}
}
