package pizza

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.laravel.com/date"
	"go.laravel.com/db"
	"go.laravel.com/event"
	"go.laravel.com/model"
	"go.laravel.com/workflow"

	laravelnats "github.com/danielmichaels/laravel-nats"

	"github.com/danielmichaels/laravel-nats-pizza/models"
)

const (
	BakeFor    = 20 * time.Second
	DriveFor   = 12 * time.Second
	RateWithin = 60 * time.Second
)

// Deliver takes an order from the kitchen to the door. A sleep is a delayed
// job on the NATS queue, and a wait holds no worker. The run stops at
// WaitFor until Claim resumes it with the cook or the driver.
type Deliver struct {
	OrderID int64 `json:"order_id"`
}

func (Deliver) WorkflowName() string { return "orders.deliver" }

func (d Deliver) Handle(run *workflow.Run) error {
	cook, err := run.WaitFor(KitchenToken(d.OrderID))
	if err != nil {
		return err
	}
	// The step saves the baking time, so an oven that heats up or cools down
	// later doesn't change a pizza that is already in it.
	bake, err := run.Step("start baking", func(ctx context.Context) (int64, error) {
		seconds := int64(BakeFor / time.Second)
		hot, err := isRunning(ctx, HotOven)
		if err != nil {
			return 0, err
		}
		if hot {
			seconds = int64(HotBakeFor / time.Second)
		}
		return seconds, setStatus(ctx, d.OrderID, models.Baking, db.Values{"cook_name": cook.Name, "bake_seconds": seconds})
	})
	if err != nil {
		return err
	}
	if err := run.Sleep(time.Duration(bake)*time.Second, workflow.Named("bake")); err != nil {
		return err
	}
	if err := run.Do("take it out of the oven", d.set(models.Ready, db.Values{})); err != nil {
		return err
	}
	booking, err := d.bookCourier(run)
	if err != nil {
		return err
	}
	if err := run.Do("hand it to the courier", d.set(models.Ready, db.Values{"courier": booking.Courier, "courier_cents": booking.Cents})); err != nil {
		return err
	}
	var driver Worker
	if booking.Courier == OwnVan {
		driver, err = run.Step("look for a hired van driver", func(ctx context.Context) (Worker, error) {
			hired, err := isRunning(ctx, HiredVan)
			if err != nil || !hired {
				return Worker{}, err
			}
			return Worker{Name: VanDriver}, nil
		})
		if err != nil {
			return err
		}
	}
	if driver.Name == "" {
		if driver, err = run.WaitFor(DriverToken(d.OrderID)); err != nil {
			return err
		}
	}
	if err := run.Do("hand it to the driver", d.set(models.Delivering, db.Values{"driver_name": driver.Name})); err != nil {
		return err
	}
	if err := run.Sleep(DriveFor, workflow.Named("drive")); err != nil {
		return err
	}
	workers := crew{cook, driver}
	if err := run.Do("hand it over", d.handOver(workers, booking.Courier)); err != nil {
		return err
	}
	rating, ok, err := run.WaitWithin(RatingToken(d.OrderID), RateWithin)
	if err != nil || !ok {
		return err
	}
	return run.Do("save the rating", func(ctx context.Context) error {
		return db.Transaction(ctx, func(ctx context.Context) error {
			_, err := db.Table("orders").WhereEq("id", d.OrderID).Update(ctx, db.Values{"rating": rating})
			if err != nil {
				return err
			}
			if err := event.Dispatch(ctx, OrderChanged{OrderID: d.OrderID, Status: models.Delivered}); err != nil {
				return err
			}
			return earn(ctx, d.OrderID, TipsForRating, workers.forRating(rating))
		})
	})
}

func (d Deliver) set(status string, values db.Values) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		return setStatus(ctx, d.OrderID, status, values)
	}
}

// PublishLocations samples all active drives once per scheduler tick.
func PublishLocations(ctx context.Context) error {
	orders, err := model.Query[models.Order]().WhereEq("status", models.Delivering).
		Select("id", "driver_name", "house", "updated_at").Get[models.Order](ctx)
	if err != nil {
		return err
	}
	now := date.Now(ctx)
	for _, order := range orders {
		if err := laravelnats.Publish(ctx, SubjectLocation, locationAt(order, now)); err != nil {
			return err
		}
	}
	return nil
}

func locationAt(order models.Order, now time.Time) Location {
	house := int(order.House)
	progress := float64(now.Sub(order.UpdatedAt)) / float64(DriveFor)
	at := Along(Route(house), progress)
	return Location{OrderID: order.ID, Driver: order.DriverName, House: house, X: at[0], Y: at[1]}
}

// bookCourier books the cheapest courier when the pizza is ready. While
// every fleet is full, the run sleeps and asks again. After CourierTries the
// store's own van takes the order, or at once while the store pays for a
// van driver.
func (d Deliver) bookCourier(run *workflow.Run) (Booking, error) {
	for try := 1; try <= CourierTries; try++ {
		b, err := run.Step(fmt.Sprintf("book a courier, try %d", try), func(ctx context.Context) (Booking, error) {
			order, err := model.Find[models.Order](ctx, d.OrderID)
			if err != nil {
				return Booking{}, err
			}
			b, err := BookCheapest(ctx, d.OrderID, int(order.House))
			if err != nil {
				// The courier may still hold a driver, so the van must not go too.
				slog.WarnContext(ctx, "no courier booked", "order_id", d.OrderID, "error", err)
				return b, nil
			}
			if b.Courier == "" {
				hired, err := isRunning(ctx, HiredVan)
				if err != nil {
					return Booking{}, err
				}
				if hired {
					b.Courier = OwnVan
				}
			}
			return b, nil
		})
		if err != nil || b.Courier != "" {
			return b, err
		}
		if try == CourierTries {
			break
		}
		if err := run.Sleep(CourierRetry, workflow.Named(fmt.Sprintf("wait for a courier, try %d", try))); err != nil {
			return Booking{}, err
		}
	}
	return Booking{Courier: OwnVan}, nil
}

func (d Deliver) handOver(workers crew, courier string) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		order, err := model.Find[models.Order](ctx, d.OrderID)
		if err != nil {
			return err
		}
		now := date.Now(ctx)
		return db.Transaction(ctx, func(ctx context.Context) error {
			if err := setStatus(ctx, d.OrderID, models.Delivered, db.Values{"delivered_at": now}); err != nil {
				return err
			}
			if err := earn(ctx, d.OrderID, TipsForDelivery, workers.forDelivery()); err != nil {
				return err
			}
			return event.Dispatch(ctx, OrderDelivered{
				OrderID: d.OrderID, Driver: workers.driver.Name, Seconds: now.Sub(order.CreatedAt).Seconds(),
				Courier: courier, CourierCents: order.CourierCents, GuestCents: order.DeliveryCents,
			})
		})
	}
}

// FindRun is the order's workflow run.
func FindRun(ctx context.Context, o models.Order) (workflow.RunInfo, bool, error) {
	if o.RunID == "" {
		return workflow.RunInfo{}, false, nil
	}
	return workflow.Find(ctx, workflow.RunID(o.RunID))
}
