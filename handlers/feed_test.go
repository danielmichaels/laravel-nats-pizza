package handlers

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

func TestSharedWireDropsOnlyStalledViewer(t *testing.T) {
	slow, fast := make(chan batch, 1), make(chan batch, 1)
	b := &broadcast{clients: map[chan batch]struct{}{slow: {}, fast: {}}}
	slow <- batch{}
	if !b.flush([]views.WireMsg{{ID: 1, Subject: "pizza.first"}, {ID: 2, Subject: "pizza.second"}}) {
		t.Fatal("render failed")
	}
	<-slow
	if _, ok := <-slow; ok {
		t.Fatal("stalled viewer still subscribed")
	}
	data := (<-fast).wire.Data.(string)
	if !strings.HasPrefix(data, "selector #wire-rows\nmode prepend\n") || strings.Index(data, "pizza.second") < 0 || strings.Index(data, "pizza.first") <= strings.Index(data, "pizza.second") {
		t.Fatalf("bad wire batch: %s", data)
	}
}

func TestSnapshotSharesConcurrentReadsAndRetriesFailures(t *testing.T) {
	var s snapshot[int]
	if _, err := s.get(t.Context(), func(context.Context) (int, error) { return 0, context.Canceled }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var calls atomic.Int32
	load := func(context.Context) (int, error) { return int(calls.Add(1)), nil }
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if v, err := s.get(t.Context(), load); err != nil || v != 1 {
				t.Errorf("got %d, %v", v, err)
			}
		})
	}
	wg.Wait()
	s.invalidate()
	if v, err := s.get(t.Context(), load); err != nil || v != 2 {
		t.Fatalf("after invalidation: %d, %v", v, err)
	}
}

func TestRefreshTargetsOrderAndBothSidesOfHandoff(t *testing.T) {
	u := update{changed: map[int64]string{42: models.Ready}}
	for _, page := range []string{"board", "stats", "drive", "kitchen", "run", "order"} {
		v := viewer{page: page, orderID: 42, orders: []models.Order{{ID: 42}}}
		if !v.refresh(t.Context(), &u) {
			t.Errorf("missed %s", page)
		}
	}
	run := viewer{page: "run", orderID: 13}
	customer := viewer{page: "order", orders: []models.Order{{ID: 13}}}
	if run.refresh(t.Context(), &u) || customer.refresh(t.Context(), &u) {
		t.Error("unrelated order caused refresh")
	}
}

func TestPlacementRefreshesOnlyItsCustomer(t *testing.T) {
	kitchen.invalidate()
	defer kitchen.invalidate()
	_, err := kitchen.get(t.Context(), func(context.Context) ([]models.Order, error) {
		return []models.Order{{ID: 42, GuestID: "owner"}, {ID: 41, GuestID: "other"}}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	u := update{changed: map[int64]string{42: models.Waiting}}
	owner := viewer{page: "order", guest: &pizza.Guest{ID: "owner"}}
	other := viewer{page: "order", guest: &pizza.Guest{ID: "other"}}
	if !owner.refresh(t.Context(), &u) || other.refresh(t.Context(), &u) {
		t.Fatal("placement refreshed the wrong customers")
	}
}
