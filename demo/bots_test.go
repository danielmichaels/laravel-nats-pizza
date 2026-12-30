package demo

import (
	"context"
	"errors"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/laraveltest"
	"go.laravel.com/schedule"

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

type unreleasedLocks struct{ *cache.MemoryStore }

func (unreleasedLocks) ReleaseLock(context.Context, string, string) (bool, error) {
	return false, errors.New("the lock was not released")
}

func TestALockThatIsNotReleasedDoesNotStopTheBotsForLong(t *testing.T) {
	app := laraveltest.New(t, laravel.Options{}, laraveltest.Env(map[string]string{
		"CACHE_STORE": "memory", "SESSION_DRIVER": "memory", "FEATURE_STORE": "memory",
		"QUEUE_CONNECTION": "sync", "DATABASE_URL": "",
	}))
	// The nightly reset exits the process at 06:00.
	app.TravelTo(time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC))
	s := schedule.New(schedule.Config{Cache: cache.New(unreleasedLocks{cache.NewMemoryStore()}, "")})
	Schedule(s)
	ctx, cancel := context.WithTimeout(app.Context(), 100*time.Millisecond)
	defer cancel()
	s.Run(ctx, nil)

	locked := func() (names []string) {
		tasks, err := s.List(app.Context(), app.Now())
		if err != nil {
			t.Fatal(err)
		}
		for _, task := range tasks {
			if task.Locked {
				names = append(names, task.Name)
			}
		}
		return names
	}
	if len(locked()) == 0 {
		t.Fatal("no task kept its lock, so this test proves nothing")
	}
	app.Travel(2 * time.Minute)
	if names := locked(); len(names) > 0 {
		t.Errorf("two minutes after a failed release, these tasks still can't run: %v", names)
	}
}
