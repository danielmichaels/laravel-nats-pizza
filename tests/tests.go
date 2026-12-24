package tests

import (
	"testing"

	"go.laravel.com/laraveltest"

	"github.com/danielmichaels/laravel-nats-pizza/bootstrap"
)

func New(t testing.TB) *laraveltest.Client {
	t.Helper()
	return laraveltest.New(t, bootstrap.Options(),
		laraveltest.Env(map[string]string{
			"DATABASE_URL":     "sqlite:database.sqlite",
			"CACHE_STORE":      "memory",
			"FEATURE_STORE":    "memory",
			"QUEUE_CONNECTION": "sync",
			"SESSION_DRIVER":   "memory",
			"NATS_OUTBOX":      "true",
		}),
		laraveltest.RefreshDatabase,
	)
}
