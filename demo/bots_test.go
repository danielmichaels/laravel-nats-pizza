package demo

import (
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/laraveltest"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

func TestOnlyOneRushRunsUntilTheCalmPasses(t *testing.T) {
	ctx := laraveltest.New(t, laravel.Options{}, laraveltest.Env(map[string]string{
		"CACHE_STORE": "memory", "SESSION_DRIVER": "memory", "FEATURE_STORE": "memory",
		"QUEUE_CONNECTION": "sync", "DATABASE_URL": "",
	})).Context()
	if err := StartRush(ctx); err != nil {
		t.Fatal(err)
	}
	first, err := pizza.CurrentRush(ctx)
	if err != nil || first == nil {
		t.Fatalf("no rush after StartRush: %v", err)
	}
	if err := cache.Put(ctx, pizza.RushKey, pizza.Rush{Name: "ended", Until: time.Now().Add(-time.Second)}, rushFor); err != nil {
		t.Fatal(err)
	}
	if err := StartRush(ctx); err != nil {
		t.Fatal(err)
	}
	if r, err := pizza.CurrentRush(ctx); err != nil || r != nil {
		t.Fatalf("a second rush started during the calm, or an ended rush still counts: %+v, %v", r, err)
	}
}
