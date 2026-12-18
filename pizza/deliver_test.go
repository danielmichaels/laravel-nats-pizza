package pizza

import (
	"testing"
	"time"

	"github.com/danielmichaels/laravel-nats-pizza/models"
)

func TestLocationFollowsElapsedDriveTime(t *testing.T) {
	start := time.Unix(100, 0)
	order := models.Order{ID: 42, DriverName: "Basil", House: 1, UpdatedAt: start}
	for _, tc := range []struct {
		elapsed time.Duration
		want    [2]float64
	}{
		{0, Store},
		{DriveFor / 2, [2]float64{160, 44}},
		{DriveFor + time.Second, Houses[1].Door},
	} {
		loc := locationAt(order, start.Add(tc.elapsed))
		if loc.OrderID != order.ID || loc.Driver != order.DriverName || loc.House != 1 || loc.X != tc.want[0] || loc.Y != tc.want[1] {
			t.Errorf("at %v got %+v, want position %v", tc.elapsed, loc, tc.want)
		}
	}
}
