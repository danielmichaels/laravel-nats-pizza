package handlers

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/danielmichaels/laravel-nats-pizza/models"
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

func TestRefreshTargetsThePagesAnOrderChanges(t *testing.T) {
	u := update{changed: map[int64]string{42: models.Ready}}
	for _, page := range []string{"store", "stats", "run"} {
		v := viewer{page: page, orderID: 42}
		if !v.refresh(&u) {
			t.Errorf("missed %s", page)
		}
	}
	other := viewer{page: "run", orderID: 13}
	if other.refresh(&u) {
		t.Error("unrelated order caused refresh")
	}
}
