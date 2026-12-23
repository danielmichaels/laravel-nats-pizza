// Package handlers serves the store's pages, its buttons, and the stream
// that keeps open pages live.
package handlers

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/model"
	"go.laravel.com/queue"
	"go.laravel.com/rate"
	"go.laravel.com/web"
	"go.laravel.com/workflow"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

func Store(r *web.Request) *web.Response {
	menu, err := pizza.MenuFor(r, pizza.GuestOf(r))
	if err != nil {
		return web.Fail(err)
	}
	b, err := board(r)
	if err != nil {
		return web.Fail(err)
	}
	return views.Render(r, views.LinePage(menu, b))
}

func Stats(r *web.Request) *web.Response {
	b, err := board(r)
	if err != nil {
		return web.Fail(err)
	}
	return views.Render(r, views.StatsPage(b))
}

const recentDeliveries = 50

func loadBoard(ctx context.Context) (views.Board, error) {
	open, err := pizza.OpenOrders().OrderBy("updated_at").OrderBy("id").Get(ctx)
	if err != nil {
		return views.Board{}, err
	}
	recent, err := model.Query[models.Order]().WhereEq("status", models.Delivered).
		OrderByDesc("delivered_at").OrderByDesc("id").Limit(recentDeliveries).Get(ctx)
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
	couriers, err := courierRows(ctx, open)
	if err != nil {
		return views.Board{}, err
	}
	b := views.Board{Open: len(open), Delivered: delivered, Average: avg, Till: till, Recent: recent, Couriers: couriers, Lanes: []views.Lane{
		{Stage: models.Waiting, Title: "Kitchen", Empty: "No tickets right now."},
		{Stage: models.Baking, Title: "Oven", Empty: "The oven is empty."},
		{Stage: models.Ready, Title: "Ready", Empty: "Nothing to deliver yet."},
		{Stage: models.Delivering, Title: "On the road", Empty: "No drivers out."},
	}}
	lane := map[string]int{models.Waiting: 0, models.Baking: 1, models.Ready: 2, models.Delivering: 3}
	for _, o := range open {
		i := lane[o.Status]
		b.Lanes[i].Orders = append(b.Lanes[i].Orders, o)
	}
	return b.WithSharedViews(), nil
}

// courierRows lists the couriers, then the store's van, with their totals
// and the drivers that open orders hold now.
func courierRows(ctx context.Context, open []models.Order) ([]views.CourierRow, error) {
	totals, turned, err := pizza.CourierStats(ctx)
	if err != nil {
		return nil, err
	}
	rows := make([]views.CourierRow, 0, len(pizza.Couriers)+1)
	for _, c := range pizza.Couriers {
		rows = append(rows, views.CourierRow{Name: c.Name, Fleet: c.Fleet, Totals: totals[c.Slug], TurnedDown: turned[c.Slug]})
	}
	rows = append(rows, views.CourierRow{Name: pizza.CourierName(pizza.OwnVan), Totals: totals[pizza.OwnVan]})
	for _, o := range open {
		if i := slices.IndexFunc(pizza.Couriers, func(c pizza.Courier) bool { return c.Slug == o.Courier }); i >= 0 {
			rows[i].Busy++
		} else if o.Courier == pizza.OwnVan {
			rows[len(rows)-1].Busy++
		}
	}
	return rows, nil
}

var (
	formNonce  = regexp.MustCompile(`^[0-9a-f]{16}$`)
	guestLimit = rate.PerMinute(3)
	ipLimit    = rate.PerMinute(10)
)

type orderForm struct {
	Pizza string `json:"pizza"`
	Nonce string `json:"nonce"`
}

func Place(r *web.Request) *web.Response {
	form, err := r.Bind[orderForm]()
	if err != nil {
		return web.Fail(err)
	}
	if !formNonce.MatchString(form.Nonce) {
		return web.Back().With("status", "The page expired. Please try again.")
	}
	g := pizza.GuestOf(r)
	p, ok, err := pizza.Find(r, g, form.Pizza)
	if err != nil {
		return web.Fail(err)
	}
	if !ok {
		return web.Back().With("status", "That pizza isn't on your menu.")
	}
	formID := "order-" + g.ID + "-" + form.Nonce
	first, err := cache.Add(r, "form."+formID, true, 5*time.Minute)
	if err != nil {
		return web.Fail(err)
	}
	if !first {
		return web.Back().With("status", "That order was already submitted.")
	}
	if err := dispatchOrder(r, g, p, formID); err != nil {
		if forgetErr := cache.Forget(r, "form."+formID); forgetErr != nil {
			return web.Fail(errors.Join(err, forgetErr))
		}
		if errors.Is(err, pizza.ErrFull) {
			return web.Back().With("status", "The kitchen is full. Try again in a minute.")
		}
		return limited(err)
	}
	return web.Back().With("status", "Your "+p.Name+" is on its way to the counter.")
}

func dispatchOrder(r *web.Request, g *pizza.Guest, p pizza.Pizza, formID string) error {
	if _, err := rate.Attempt(r, "order:"+g.ID, guestLimit); err != nil {
		return err
	}
	if _, err := rate.Attempt(r, "order-ip:"+r.IPNetwork(), ipLimit); err != nil {
		return err
	}
	open, err := pizza.Open(r)
	if err != nil {
		return err
	}
	if open >= pizza.MaxOpen {
		return pizza.ErrFull
	}
	job := pizza.PlaceOrder{GuestID: g.ID, GuestName: g.Name, Pizza: p.Slug, FormID: formID}
	_, err = queue.DeduplicationID(formID).Dispatch(r, job)
	return err
}

func limited(err error) *web.Response {
	if tooMany, ok := errors.AsType[*rate.TooManyAttemptsError](err); ok {
		return web.Back().With("status", "Slow down. You can order again in "+strconv.Itoa(int(tooMany.RetryAfter.Seconds())+1)+" seconds.")
	}
	return web.Fail(err)
}

func Accept(r *web.Request) *web.Response {
	order, err := model.FromRoute[models.Order](r)
	if err != nil {
		return web.Fail(err)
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

func ClaimDelivery(r *web.Request) *web.Response {
	order, err := model.FromRoute[models.Order](r)
	if err != nil {
		return web.Fail(err)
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

type ratingForm struct {
	Rating int64 `json:"rating"`
}

func Rate(r *web.Request) *web.Response {
	order, err := model.FromRoute[models.Order](r)
	if err != nil {
		return web.Fail(err)
	}
	if order.GuestID != pizza.GuestOf(r).ID {
		return web.Abort(http.StatusForbidden)
	}
	form, err := r.Bind[ratingForm]()
	if err != nil || form.Rating < 1 || form.Rating > 5 {
		return web.Back().With("status", "Pick one to five stars.")
	}
	ok, err := pizza.Claim(r, pizza.RatingToken(order.ID), form.Rating)
	if err != nil {
		return web.Fail(err)
	}
	if !ok {
		return web.Back().With("status", "Too late to rate that one.")
	}
	return web.Back().With("status", "Thanks for the "+strconv.FormatInt(form.Rating, 10)+" stars.")
}

func Order(r *web.Request) *web.Response {
	order, err := model.FromRoute[models.Order](r)
	if err != nil {
		return web.Fail(err)
	}
	run, found, err := runOf(r, order)
	if err != nil {
		return web.Fail(err)
	}
	return views.Render(r, views.OrderPage(order, run, found))
}

func Source(r *web.Request) *web.Response {
	html, err := views.SourceHTML(r.PathValue("example"))
	if err != nil {
		return web.Fail(err)
	}
	if html == "" {
		return web.Abort(http.StatusNotFound)
	}
	return web.HTML(html)
}

func Receipt(r *web.Request) *web.Response {
	order, err := model.FromRoute[models.Order](r)
	if err != nil {
		return web.Fail(err)
	}
	if order.GuestID != pizza.GuestOf(r).ID {
		return web.Abort(http.StatusNotFound)
	}
	return views.Render(r, views.Receipt(order)).WithHeader("Cache-Control", "private, no-store")
}

func runOf(ctx context.Context, o models.Order) (workflow.RunInfo, bool, error) {
	if o.RunID == "" {
		return workflow.RunInfo{}, false, nil
	}
	return workflow.Find(ctx, workflow.RunID(o.RunID))
}
