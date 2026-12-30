package pizza

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/laraveltest"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

func tillWith(t *testing.T, cents int64) (*laraveltest.Client, context.Context) {
	t.Helper()
	app := laraveltest.New(t, laravel.Options{Packages: []laravel.Package{laravelnats.Install()}}, laraveltest.Env(map[string]string{
		"CACHE_STORE": "memory", "SESSION_DRIVER": "memory", "FEATURE_STORE": "memory",
		"QUEUE_CONNECTION": "sync", "DATABASE_URL": "",
	}))
	if err := ring(app.Context(), OrderPlaced{OrderID: 1, Quote: Quote{Pizza: cents}}); err != nil {
		t.Fatal(err)
	}
	return app, app.Context()
}

func balance(t *testing.T, ctx context.Context) int64 {
	t.Helper()
	till, err := TillTotals(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return till.Balance
}

func TestGuestsCannotSpendTheSameMoneyTwice(t *testing.T) {
	// Real threads, so the goroutines interleave even on one CPU.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	oven, _ := FindUpgrade(HotOven)
	van, _ := FindUpgrade(HiredVan)
	for name, test := range map[string]struct {
		cents, left int64
		buy         func(i int) Upgrade
		lost        error
	}{
		"one upgrade, money for all":     {TillMax, TillMax - oven.Cents, func(int) Upgrade { return oven }, ErrRunning},
		"two upgrades, money for either": {van.Cents + oven.Cents - 1, -1, func(i int) Upgrade { return []Upgrade{oven, van}[i%2] }, nil},
	} {
		t.Run(name, func(t *testing.T) {
			_, ctx := tillWith(t, test.cents)
			start := make(chan struct{})
			var wg sync.WaitGroup
			var mu sync.Mutex
			var spent int64
			for i := range 20 {
				wg.Go(func() {
					<-start
					u := test.buy(i)
					err := Buy(ctx, &Guest{ID: fmt.Sprint(i), Name: "Guest"}, u)
					mu.Lock()
					defer mu.Unlock()
					if err == nil {
						spent += u.Cents
					} else if !errors.Is(err, ErrRunning) && (test.lost == ErrRunning || !errors.Is(err, ErrShort)) {
						t.Error(err)
					}
				})
			}
			close(start)
			wg.Wait()
			got := balance(t, ctx)
			if got != test.cents-spent || got < 0 || test.left >= 0 && got != test.left {
				t.Errorf("the till has %d after sales of %d from %d", got, spent, test.cents)
			}
			running, err := Running(ctx)
			if err != nil || len(running) != 1 {
				t.Errorf("running upgrades %v, %v, want exactly the one that was paid for", running, err)
			}
		})
	}
}

func TestAFailedPurchaseCostsNothingAndASuccessStartsTheWait(t *testing.T) {
	oven, _ := FindUpgrade(HotOven)
	van, _ := FindUpgrade(HiredVan)
	app, ctx := tillWith(t, oven.Cents+van.Cents-1)
	g := &Guest{ID: "one", Name: "Cheesy Basil"}
	sale, _ := FindUpgrade(FlashSale)
	if err := Buy(ctx, g, sale); !errors.Is(err, ErrShort) {
		t.Fatalf("bought a flash sale without the money: %v", err)
	}
	if rush, err := CurrentRush(ctx); err != nil || rush != nil {
		t.Fatalf("an unpaid flash sale started a rush: %v, %v", rush, err)
	}
	if err := Buy(ctx, g, oven); err != nil {
		t.Fatalf("a failed purchase held off the next one: %v", err)
	}
	if err := Buy(ctx, g, van); !errors.Is(err, ErrTooSoon) {
		t.Fatalf("a second purchase within a minute returned %v", err)
	}
	app.Travel(BuyEvery)
	if err := Buy(ctx, g, oven); !errors.Is(err, ErrRunning) {
		t.Fatalf("bought an oven that is already running: %v", err)
	}
	app.Travel(oven.Lasts - BuyEvery)
	if running, err := Running(ctx); err != nil || len(running) != 0 {
		t.Fatalf("the oven didn't wear off: %v, %v", running, err)
	}
	if got := balance(t, ctx); got != van.Cents-1 {
		t.Errorf("the till has %d, want %d", got, van.Cents-1)
	}
}

func TestTheTillStopsFillingAtItsLimit(t *testing.T) {
	_, ctx := tillWith(t, TillMax-100)
	if err := ring(ctx, OrderPlaced{OrderID: 2, Quote: Quote{Pizza: 1500, Surcharge: 150, Delivery: 300}}); err != nil {
		t.Fatal(err)
	}
	till, err := TillTotals(ctx)
	if err != nil || till.Balance != TillMax || till.Total() != TillMax-100+1950 {
		t.Errorf("balance %d, taken %d, %v", till.Balance, till.Total(), err)
	}
}

func TestAFlashSaleIsARushAndWaitsForTheOneThatIsOn(t *testing.T) {
	sale, _ := FindUpgrade(FlashSale)
	app, ctx := tillWith(t, TillMax)
	if err := DeclareRush(ctx, "Lunch rush", sale.Lasts); err != nil {
		t.Fatal(err)
	}
	g := &Guest{ID: "one", Name: "Cheesy Basil"}
	if err := Buy(ctx, g, sale); !errors.Is(err, ErrRunning) || balance(t, ctx) != TillMax {
		t.Fatalf("bought a rush during a rush: %v", err)
	}
	app.Travel(sale.Lasts)
	if err := Buy(ctx, g, sale); err != nil {
		t.Fatal(err)
	}
	if rush, err := CurrentRush(ctx); err != nil || rush == nil || rush.Name != sale.Name || balance(t, ctx) != TillMax-sale.Cents {
		t.Errorf("after the sale the rush is %+v, %v, and the till has %d", rush, err, balance(t, ctx))
	}
}
