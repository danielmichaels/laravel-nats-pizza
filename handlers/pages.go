// Package handlers serves the store's pages, its buttons, and the stream
// that keeps open pages live.
package handlers

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/db"
	"go.laravel.com/model"
	"go.laravel.com/queue"
	"go.laravel.com/rate"
	"go.laravel.com/web"
	"go.laravel.com/workflow"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

func Board(r *web.Request) *web.Response {
	b, err := board(r)
	if err != nil {
		return web.Fail(err)
	}
	return views.Render(r, views.BoardPage(b, nil))
}

func Stats(r *web.Request) *web.Response {
	b, err := board(r)
	if err != nil {
		return web.Fail(err)
	}
	return views.Render(r, views.StatsPage(b))
}

func board(ctx context.Context) (views.Board, error) {
	open, err := model.Query[models.Order]().WhereNe("status", models.Delivered).OrderBy("updated_at").Get(ctx)
	if err != nil {
		return views.Board{}, err
	}
	delivered, avg, err := pizza.Stats(ctx)
	if err != nil {
		return views.Board{}, err
	}
	till, err := pizza.TillTotals(ctx)
	if err != nil {
		return views.Board{}, err
	}
	b := views.Board{Open: len(open), Delivered: delivered, Average: avg, Till: till, Lanes: []views.Lane{
		{Title: "Waiting for kitchen"}, {Title: "In the oven"}, {Title: "Ready for a driver"}, {Title: "On the road"},
	}}
	lane := map[string]int{models.Waiting: 0, models.Baking: 1, models.Ready: 2, models.Delivering: 3}
	for _, o := range open {
		i := lane[o.Status]
		b.Lanes[i].Orders = append(b.Lanes[i].Orders, o)
	}
	return b, nil
}

func Customer(r *web.Request) *web.Response {
	g := pizza.GuestOf(r)
	menu, err := pizza.MenuFor(r, g)
	if err != nil {
		return web.Fail(err)
	}
	orders, err := guestOrders(r, g)
	if err != nil {
		return web.Fail(err)
	}
	return views.Render(r, views.CustomerPage(menu, orders))
}

func guestOrders(ctx context.Context, g *pizza.Guest) ([]models.Order, error) {
	return model.Query[models.Order]().WhereEq("guest_id", g.ID).OrderByDesc("id").Limit(3).Get(ctx)
}

var (
	guestLimit = rate.PerMinute(3)
	ipLimit    = rate.PerMinute(10)
)

func Place(r *web.Request) *web.Response {
	g := pizza.GuestOf(r)
	p, ok, err := pizza.Find(r, g, r.FormValue("pizza"))
	if err != nil {
		return web.Fail(err)
	}
	if !ok {
		return web.Back().With("status", "That pizza isn't on your menu.")
	}
	nonce := r.FormValue("nonce")
	if len(nonce) != 16 {
		return web.Back().With("status", "The page expired. Please try again.")
	}
	formID := "order-" + g.ID + "-" + nonce
	// A repeat of a form skips the rate limits, so a double-click counts
	// once. The queue then drops the repeat by its deduplication ID.
	first, err := cache.Add(r, "form:"+formID, true, 5*time.Minute)
	if err != nil {
		return web.Fail(err)
	}
	if first {
		if res := limit(r, g, formID); res != nil {
			return res
		}
	}
	open, err := pizza.Open(r)
	if err != nil {
		return web.Fail(err)
	}
	if open >= pizza.MaxOpen {
		return web.Back().With("status", "The kitchen is full. Try again in a minute.")
	}
	job := pizza.PlaceOrder{GuestID: g.ID, GuestName: g.Name, Pizza: p.Slug}
	if _, err := queue.DeduplicationID(formID).Dispatch(r, job); err != nil {
		return web.Fail(err)
	}
	return web.Back().With("status", "Your "+p.Name+" is on its way to the counter.")
}

// limit counts the order against the guest's and the IP's limits. When a
// limit stops it, it forgets the form, so sending the form again counts
// again instead of passing as a repeat.
func limit(r *web.Request, g *pizza.Guest, formID string) *web.Response {
	_, err := rate.Attempt(r, "order:"+g.ID, guestLimit)
	if err == nil {
		_, err = rate.Attempt(r, "order-ip:"+r.IP(), ipLimit)
	}
	if err == nil {
		return nil
	}
	if forgetErr := cache.Forget(r, "form:"+formID); forgetErr != nil {
		return web.Fail(forgetErr)
	}
	return limited(err)
}

func limited(err error) *web.Response {
	if tooMany, ok := errors.AsType[*rate.TooManyAttemptsError](err); ok {
		return web.Back().With("status", "Slow down. You can order again in "+strconv.Itoa(int(tooMany.RetryAfter.Seconds())+1)+" seconds.")
	}
	return web.Fail(err)
}

func Kitchen(r *web.Request) *web.Response {
	orders, err := kitchenOrders(r)
	if err != nil {
		return web.Fail(err)
	}
	return views.Render(r, views.KitchenPage(orders))
}

func kitchenOrders(ctx context.Context) ([]models.Order, error) {
	return model.Query[models.Order]().WhereIn("status", []any{models.Waiting, models.Baking}).OrderBy("id").Get(ctx)
}

func Accept(r *web.Request) *web.Response {
	order, res := find(r)
	if res != nil {
		return res
	}
	ok, err := pizza.Claim(r, pizza.KitchenToken(order.ID), pizza.GuestOf(r).Name)
	if err != nil {
		return web.Fail(err)
	}
	if !ok {
		return web.Back().With("status", "Someone else took ticket #"+strconv.FormatInt(order.ID, 10)+".")
	}
	return web.Back().With("status", "Ticket #"+strconv.FormatInt(order.ID, 10)+" is yours. Into the oven it goes.")
}

func Drive(r *web.Request) *web.Response {
	orders, err := driveOrders(r)
	if err != nil {
		return web.Fail(err)
	}
	return views.Render(r, views.DrivePage(orders))
}

func driveOrders(ctx context.Context) ([]models.Order, error) {
	return model.Query[models.Order]().WhereIn("status", []any{models.Ready, models.Delivering}).OrderBy("id").Get(ctx)
}

func ClaimDelivery(r *web.Request) *web.Response {
	order, res := find(r)
	if res != nil {
		return res
	}
	ok, err := pizza.Claim(r, pizza.DriverToken(order.ID), pizza.GuestOf(r).Name)
	if err != nil {
		return web.Fail(err)
	}
	if !ok {
		return web.Back().With("status", "Someone else took order #"+strconv.FormatInt(order.ID, 10)+".")
	}
	return web.Back().With("status", "It's yours. Order #"+strconv.FormatInt(order.ID, 10)+" leaves now.")
}

func Rate(r *web.Request) *web.Response {
	order, res := find(r)
	if res != nil {
		return res
	}
	if order.GuestID != pizza.GuestOf(r).ID {
		return web.Abort(http.StatusForbidden)
	}
	n, err := strconv.ParseInt(r.FormValue("rating"), 10, 64)
	if err != nil || n < 1 || n > 5 {
		return web.Back().With("status", "Pick one to five stars.")
	}
	ok, err := pizza.Claim(r, pizza.RatingToken(order.ID), n)
	if err != nil {
		return web.Fail(err)
	}
	if !ok {
		return web.Back().With("status", "Too late to rate that one.")
	}
	return web.Back().With("status", "Thanks for the "+strconv.FormatInt(n, 10)+" stars.")
}

func Order(r *web.Request) *web.Response {
	order, res := find(r)
	if res != nil {
		return res
	}
	run, found, err := runOf(r, order)
	if err != nil {
		return web.Fail(err)
	}
	return views.Render(r, views.OrderPage(order, run, found))
}

func runOf(ctx context.Context, o models.Order) (workflow.RunInfo, bool, error) {
	if o.RunID == "" {
		return workflow.RunInfo{}, false, nil
	}
	return workflow.Find(ctx, workflow.RunID(o.RunID))
}

func find(r *web.Request) (models.Order, *web.Response) {
	id, err := r.PathInt("order")
	if err != nil {
		return models.Order{}, web.Abort(http.StatusNotFound)
	}
	order, err := model.Find[models.Order](r, id)
	if db.IsNotFound(err) {
		return order, web.Abort(http.StatusNotFound)
	}
	if err != nil {
		return order, web.Fail(err)
	}
	return order, nil
}
