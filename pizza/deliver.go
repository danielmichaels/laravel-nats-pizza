package pizza

import (
	"context"
	"time"

	"go.laravel.com/db"
	"go.laravel.com/event"
	"go.laravel.com/model"
	"go.laravel.com/workflow"

	laravelnats "github.com/danielmichaels/laravel-nats"

	"github.com/danielmichaels/laravel-nats-pizza/models"
)

const (
	BotAfter   = 30 * time.Second
	BakeFor    = 20 * time.Second
	DriveFor   = 12 * time.Second
	RateWithin = 60 * time.Second
)

// Deliver takes an order from the kitchen to the door. Each sleep and wait
// is a delayed job on the NATS queue. When nobody claims a wait in time, a
// bot does the job.
type Deliver struct {
	OrderID int64 `json:"order_id"`
}

func (Deliver) WorkflowName() string { return "orders.deliver" }

func (d Deliver) Handle(run *workflow.Run) error {
	cook, err := waitOrBot(run, KitchenToken(d.OrderID), "send a bot cook")
	if err != nil {
		return err
	}
	if err := run.Do("start baking", d.set(models.Baking, db.Values{"cook_name": cook})); err != nil {
		return err
	}
	if err := run.Sleep(BakeFor, workflow.Named("bake")); err != nil {
		return err
	}
	if err := run.Do("take it out of the oven", d.set(models.Ready, db.Values{})); err != nil {
		return err
	}
	driver, err := waitOrBot(run, DriverToken(d.OrderID), "send a bot driver")
	if err != nil {
		return err
	}
	if err := run.Do("hand it to the driver", d.set(models.Delivering, db.Values{"driver_name": driver})); err != nil {
		return err
	}
	if err := run.Do("drive", d.drive(driver), workflow.Timeout(DriveFor+10*time.Second)); err != nil {
		return err
	}
	if err := run.Do("hand it over", d.handOver(driver)); err != nil {
		return err
	}
	rating, ok, err := run.WaitWithin(RatingToken(d.OrderID), RateWithin)
	if err != nil || !ok {
		return err
	}
	return run.Do("save the rating", func(ctx context.Context) error {
		_, err := db.Table("orders").WhereEq("id", d.OrderID).Update(ctx, db.Values{"rating": rating})
		if err != nil {
			return err
		}
		return event.Dispatch(ctx, OrderChanged{OrderID: d.OrderID, Status: models.Delivered})
	})
}

func waitOrBot(run *workflow.Run, token workflow.Token[string], bot string) (string, error) {
	who, ok, err := run.WaitWithin(token, BotAfter)
	if err != nil || ok {
		return who, err
	}
	return run.Step(bot, func(ctx context.Context) (string, error) {
		return Name() + " (bot)", nil
	})
}

func (d Deliver) set(status string, values db.Values) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		return setStatus(ctx, d.OrderID, status, values)
	}
}

// drive publishes the driver's position once a second on core NATS, from
// the store to the house.
func (d Deliver) drive(driver string) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		order, err := model.Find[models.Order](ctx, d.OrderID)
		if err != nil {
			return err
		}
		house := Houses[int(order.House)%len(Houses)]
		steps := int(DriveFor / time.Second)
		for i := 0; i <= steps; i++ {
			f := float64(i) / float64(steps)
			loc := Location{
				OrderID: d.OrderID, Driver: driver, House: int(order.House),
				X: Store[0] + (house[0]-Store[0])*f, Y: Store[1] + (house[1]-Store[1])*f,
			}
			if err := laravelnats.Publish(ctx, SubjectLocation, loc); err != nil {
				return err
			}
			if i < steps {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(time.Second):
				}
			}
		}
		return nil
	}
}

func (d Deliver) handOver(driver string) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		order, err := model.Find[models.Order](ctx, d.OrderID)
		if err != nil {
			return err
		}
		now := time.Now()
		return db.Transaction(ctx, func(ctx context.Context) error {
			if err := setStatus(ctx, d.OrderID, models.Delivered, db.Values{"delivered_at": now}); err != nil {
				return err
			}
			return event.Dispatch(ctx, OrderDelivered{OrderID: d.OrderID, Driver: driver, Seconds: now.Sub(order.CreatedAt).Seconds()})
		})
	}
}
