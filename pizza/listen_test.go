package pizza

import (
	"runtime"
	"sync"
	"testing"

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
	want := Till{Orders: 100, Pizzas: 100*1000 + 5050, Surcharges: 5050, Delivery: 100 * 300}
	if got != want {
		t.Fatalf("till = %+v, want %+v", got, want)
	}
}
