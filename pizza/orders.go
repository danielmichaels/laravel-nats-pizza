package pizza

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/db"
	"go.laravel.com/event"
	"go.laravel.com/model"
	"go.laravel.com/workflow"

	laravelnats "github.com/danielmichaels/laravel-nats"

	"github.com/danielmichaels/laravel-nats-pizza/models"
)

// MaxOpen is how many orders the store takes at once.
const MaxOpen = 50

var ErrFull = errors.New("the store is full")

// Store is where the drivers start, and Houses are where they go, on the
// map's 320 by 200 grid.
var (
	Store  = [2]float64{160, 100}
	Houses = [][2]float64{
		{40, 30}, {105, 30}, {210, 26}, {280, 40}, {48, 100}, {255, 100},
		{30, 172}, {100, 182}, {200, 172}, {290, 160}, {120, 70}, {200, 132},
	}
)

func Open(ctx context.Context) (int, error) {
	return model.Query[models.Order]().WhereNe("status", models.Delivered).Count(ctx)
}

// Place asks the pricing service for a quote, then saves the order, its
// messages, and its workflow run in one transaction.
func Place(ctx context.Context, g *Guest, p Pizza) (models.Order, error) {
	open, err := Open(ctx)
	if err != nil {
		return models.Order{}, err
	}
	if open >= MaxOpen {
		return models.Order{}, ErrFull
	}
	cents := p.Cents
	quote, err := laravelnats.Request[QuoteReply](ctx, SubjectQuote, QuoteRequest{Pizza: p.Slug, Cents: p.Cents})
	if err != nil {
		slog.WarnContext(ctx, "no price quote, using the menu price", "error", err)
	} else {
		cents = quote.Cents
	}
	order := models.Order{
		GuestID: g.ID, GuestName: g.Name, Pizza: p.Slug, PizzaName: p.Name,
		Cents: cents, Status: models.Waiting, House: int64(rand.IntN(len(Houses))),
	}
	err = db.Transaction(ctx, func(ctx context.Context) error {
		if err := model.Create(ctx, &order); err != nil {
			return err
		}
		if err := event.Dispatch(ctx, OrderPlaced{OrderID: order.ID, Pizza: p.Name, Guest: g.Name, Cents: cents}); err != nil {
			return err
		}
		if err := event.Dispatch(ctx, OrderChanged{OrderID: order.ID, Status: order.Status}); err != nil {
			return err
		}
		id, err := workflow.Start(ctx, Deliver{OrderID: order.ID})
		if err != nil {
			return err
		}
		return model.Update(ctx, &order, db.Values{"run_id": string(id)})
	})
	return order, err
}

// Price answers quote requests. A busy kitchen costs more.
func Price(ctx context.Context, req QuoteRequest) (QuoteReply, error) {
	if req.Cents <= 0 {
		return QuoteReply{}, laravelnats.Reject(errors.New("a pizza needs a price"))
	}
	open, err := Open(ctx)
	if err != nil {
		return QuoteReply{}, err
	}
	if open >= 5 {
		return QuoteReply{Cents: req.Cents * 11 / 10, Note: fmt.Sprintf("busy kitchen: %d open orders, +10%%", open)}, nil
	}
	return QuoteReply{Cents: req.Cents, Note: "menu price"}, nil
}

func KitchenToken(id int64) workflow.Token[string] {
	return workflow.Token[string](fmt.Sprintf("pizza.orders.%d.kitchen", id))
}

func DriverToken(id int64) workflow.Token[string] {
	return workflow.Token[string](fmt.Sprintf("pizza.orders.%d.driver", id))
}

func RatingToken(id int64) workflow.Token[int64] {
	return workflow.Token[int64](fmt.Sprintf("pizza.orders.%d.rating", id))
}

// Claim gives the token's run the value, once. The cache lock stops two
// cooks or two drivers who click at the same time.
func Claim[T any](ctx context.Context, token workflow.Token[T], value T) (bool, error) {
	got, err := cache.Lock("claim:"+string(token), 10*time.Minute).Acquire(ctx)
	if err != nil || !got {
		return false, err
	}
	resumed, err := workflow.Resume(ctx, token, value)
	return resumed == workflow.ResumeDelivered, err
}

func setStatus(ctx context.Context, id int64, status string, values db.Values) error {
	values["status"] = status
	values["updated_at"] = time.Now()
	if _, err := db.Table("orders").WhereEq("id", id).Update(ctx, values); err != nil {
		return err
	}
	return event.Dispatch(ctx, OrderChanged{OrderID: id, Status: status})
}
