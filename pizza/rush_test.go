package pizza

import (
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/laraveltest"
)

func TestOnlyOneRushRunsUntilTheCalmPasses(t *testing.T) {
	ctx := laraveltest.New(t, laravel.Options{}, laraveltest.Env(map[string]string{
		"CACHE_STORE": "memory", "SESSION_DRIVER": "memory", "FEATURE_STORE": "memory",
		"QUEUE_CONNECTION": "sync", "DATABASE_URL": "",
	})).Context()
	if err := StartRush(ctx); err != nil {
		t.Fatal(err)
	}
	first, err := CurrentRush(ctx)
	if err != nil || first == nil {
		t.Fatalf("no rush after StartRush: %v", err)
	}
	if err := cache.Put(ctx, RushKey, Rush{Name: "ended", Until: time.Now().Add(-time.Second)}, RushFor); err != nil {
		t.Fatal(err)
	}
	if err := StartRush(ctx); err != nil {
		t.Fatal(err)
	}
	if r, err := CurrentRush(ctx); err != nil || r != nil {
		t.Fatalf("a second rush started during the calm, or an ended rush still counts: %+v, %v", r, err)
	}
}
