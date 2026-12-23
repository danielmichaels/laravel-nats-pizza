package views

import (
	"os"
	"testing"
	"time"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

func TestDeliveredKeepsTheGuestsRateableOrders(t *testing.T) {
	now, old := time.Now(), time.Now().Add(-2*pizza.RateWithin)
	order := func(id int64, guest string, at time.Time, rating int64) models.Order {
		return models.Order{ID: id, GuestID: guest, Status: models.Delivered, DeliveredAt: &at, Rating: rating}
	}
	shown := delivered([]models.Order{
		order(7, "a", now, 0), order(6, "b", now, 0), order(5, "c", now, 0),
		order(4, "me", now, 0), order(3, "me", now, 5), order(2, "me", old, 0), order(1, "d", now, 0),
	}, "me")
	var ids []int64
	for _, o := range shown {
		ids = append(ids, o.ID)
	}
	if len(ids) != 4 || ids[3] != 4 {
		t.Errorf("showed %v, want the latest three and order 4", ids)
	}
}

func TestEveryGoExampleFindsItsCode(t *testing.T) {
	Source = os.DirFS("..")
	for _, example := range examples {
		for _, part := range example.parts {
			if code, _ := part.read(); code == "" {
				t.Errorf("%s: %s has no code from %q to %q", example.id, part.file, part.start, part.end)
			}
		}
	}
}
