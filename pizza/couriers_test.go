package pizza

import (
	"errors"
	"runtime"
	"sync"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/laraveltest"

	laravelnats "github.com/danielmichaels/laravel-nats"
)

func TestCourierBooksAtMostItsFleetAndOnceAnOrder(t *testing.T) {
	ctx := laraveltest.New(t, laravel.Options{Packages: []laravel.Package{laravelnats.Install()}}, laraveltest.Env(map[string]string{
		"CACHE_STORE": "memory", "SESSION_DRIVER": "memory", "FEATURE_STORE": "memory",
		"QUEUE_CONNECTION": "sync", "DATABASE_URL": "",
	})).Context()
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	c := Couriers[0]
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	booked, full := map[int]int64{}, 0
	for order := int64(1); order <= int64(c.Fleet)+3; order++ {
		wg.Go(func() {
			<-start
			b, err := c.reserve(ctx, order, 0)
			mu.Lock()
			defer mu.Unlock()
			var refused *laravelnats.ReplyError
			switch {
			case errors.As(err, &refused) && refused.Code == FleetFull:
				full++
			case err != nil:
				t.Error(err)
			default:
				if other, taken := booked[b.Slot]; taken {
					t.Errorf("orders %d and %d share driver %d", other, order, b.Slot)
				}
				booked[b.Slot] = order
			}
		})
	}
	close(start)
	wg.Wait()
	if len(booked) != c.Fleet || full != 3 {
		t.Fatalf("booked %d drivers and refused %d orders, want %d and 3", len(booked), full, c.Fleet)
	}

	order := booked[1]
	again, err := c.reserve(ctx, order, 0)
	if err != nil || again.Slot != 1 {
		t.Fatalf("a repeated booking for order %d got %+v, %v, want driver 1", order, again, err)
	}
	if _, err := c.quote(ctx, CourierRequest{}); err == nil {
		t.Fatal("a full fleet quoted a price")
	}
	for range 2 {
		if err := c.release(ctx, OrderDelivered{OrderID: order, Courier: c.Slug}); err != nil {
			t.Fatal(err)
		}
	}
	q, err := c.quote(ctx, CourierRequest{House: 0})
	if err != nil || q.Busy != c.Fleet-1 || q.Cents != c.price(c.Fleet-1, 0) {
		t.Fatalf("after one delivery got %+v, %v, want %d busy", q, err, c.Fleet-1)
	}
}
