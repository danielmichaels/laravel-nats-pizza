package pizza

import (
	"runtime"
	"sync"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/laraveltest"
)

func TestRingCountsEachOrderOnceUnderRepeatsAndConcurrency(t *testing.T) {
	ctx := laraveltest.New(t, laravel.Options{}, laraveltest.Env(map[string]string{
		"CACHE_STORE": "memory", "SESSION_DRIVER": "memory", "FEATURE_STORE": "memory",
		"QUEUE_CONNECTION": "sync", "DATABASE_URL": "",
	})).Context()
	// Real threads, so the goroutines interleave even on one CPU.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for id := int64(1); id <= 100; id++ {
		for range 2 {
			wg.Go(func() {
				<-start
				e := OrderPlaced{OrderID: id, Quote: Quote{Pizza: 1000 + id, Surcharge: id, Delivery: 300}}
				if err := ring(ctx, e); err != nil {
					t.Error(err)
				}
			})
		}
	}
	close(start)
	wg.Wait()
	got, err := TillTotals(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := Till{Orders: 100, Pizzas: 100*1000 + 5050, Surcharges: 5050, Delivery: 100 * 300, Balance: 100*1300 + 2*5050}
	if got != want {
		t.Fatalf("till = %+v, want %+v", got, want)
	}
}

func TestDeliveryRetryKeepsCountAndAverageTogether(t *testing.T) {
	ctx := laraveltest.New(t, laravel.Options{}, laraveltest.Env(map[string]string{
		"CACHE_STORE": "memory", "SESSION_DRIVER": "memory", "FEATURE_STORE": "memory",
		"QUEUE_CONNECTION": "sync", "DATABASE_URL": "",
	})).Context()
	first := OrderDelivered{OrderID: 1, Seconds: 10, Courier: "youber", CourierCents: 480, GuestCents: 300}
	for _, e := range []OrderDelivered{first, {OrderID: 2, Seconds: 20, Courier: "youber", CourierCents: 530, GuestCents: 410}, first, {OrderID: 3, Seconds: 15}} {
		if err := countDelivery(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	if n, avg, err := Stats(ctx); err != nil || n != 3 || avg != 15*time.Second {
		t.Fatalf("got %d deliveries averaging %v, err=%v", n, avg, err)
	}
	totals, _, err := CourierStats(ctx)
	want := CourierTotals{Deliveries: 2, CourierCents: 1010, GuestCents: 710}
	if err != nil || len(totals) != 1 || totals["youber"] != want {
		t.Fatalf("courier totals %+v, err=%v, want only youber %+v", totals, err, want)
	}
}
