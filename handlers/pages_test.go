package handlers

import (
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/date"
	"go.laravel.com/db"
	"go.laravel.com/db/sqlite"
	"go.laravel.com/laraveltest"
	"go.laravel.com/model"

	"github.com/danielmichaels/laravel-nats-pizza/database/migrations"
	"github.com/danielmichaels/laravel-nats-pizza/models"
)

func TestBoardLimitsByDeliveryTime(t *testing.T) {
	ctx := laraveltest.New(t, laravel.Options{Drivers: []db.Driver{sqlite.Driver}, Migrations: migrations.All},
		laraveltest.Env(map[string]string{
			"DATABASE_URL": "sqlite:database.sqlite", "CACHE_STORE": "memory",
			"FEATURE_STORE": "memory", "QUEUE_CONNECTION": "sync", "SESSION_DRIVER": "memory",
		}), laraveltest.RefreshDatabase).Context()

	now := date.Now(ctx)
	var first models.Order
	for i := range recentDeliveries + 1 {
		at := now.Add(-time.Duration(i) * time.Minute)
		order := models.Order{Status: models.Delivered, DeliveredAt: &at}
		if err := model.Create(ctx, &order); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = order
		}
	}
	b, err := loadBoard(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Recent) != recentDeliveries || b.Recent[0].ID != first.ID {
		t.Fatal("the first order placed was the last delivered and should lead the board")
	}
}
