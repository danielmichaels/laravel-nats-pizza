package orders

import (
	"errors"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/model"
	"go.laravel.com/queue"
	"go.laravel.com/rate"
	"go.laravel.com/validation"
	"go.laravel.com/validation/rule"
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

var (
	guestLimit = rate.PerMinute(3)
	ipLimit    = rate.PerMinute(10)
)

type NewOrder struct {
	Pizza string `json:"pizza"`
	Nonce string `json:"nonce"`
}

func (f *NewOrder) Rules() validation.Rules {
	const expired = "The page expired. Please try again."
	return validation.For(f,
		rule.Field(&f.Pizza, rule.Required),
		rule.Field(&f.Nonce, rule.Required.Message(expired), rule.Regex(`^[0-9a-f]{16}$`).Message(expired)),
	)
}

func Store(r *web.Request) *web.Response {
	form, err := r.Validate[NewOrder]()
	if err != nil {
		return web.Fail(err)
	}
	g := pizza.GuestOf(r)
	p, ok, err := pizza.Find(r, g, form.Pizza)
	if err != nil {
		return web.Fail(err)
	}
	if !ok {
		return web.Invalid("pizza", "That pizza isn't on your menu.")
	}

	formID := "order-" + g.ID + "-" + form.Nonce
	first, err := cache.Add(r, "form."+formID, true, 5*time.Minute)
	if err != nil {
		return web.Fail(err)
	}
	if !first {
		return web.Invalid("nonce", "That order was already submitted.")
	}
	if err := queueOrder(r, g, p, formID); err != nil {
		return web.Fail(errors.Join(err, cache.Forget(r, "form."+formID)))
	}
	return web.Back().With("status", "Your "+p.Name+" is on its way to the counter.")
}

func Show(r *web.Request) *web.Response {
	order, err := model.FromRoute[models.Order](r)
	if err != nil {
		return web.Fail(err)
	}
	run, found, err := pizza.FindRun(r, order)
	if err != nil {
		return web.Fail(err)
	}
	return views.Render(r, views.OrderPage(order, run, found))
}

// queueOrder answers a busy guest or a full kitchen now. The job checks the
// kitchen again when it saves the order.
func queueOrder(r *web.Request, g *pizza.Guest, p pizza.Pizza, formID string) error {
	if err := limit(r, g); err != nil {
		return err
	}
	open, err := pizza.Open(r)
	if err != nil {
		return err
	}
	if open >= pizza.MaxOpen {
		return &web.InputError{Fields: validation.Errors{{Field: "pizza", Messages: []string{"The kitchen is full. Try again in a minute."}}}}
	}
	job := pizza.PlaceOrder{GuestID: g.ID, GuestName: g.Name, Pizza: p.Slug, FormID: formID}
	_, err = queue.DeduplicationID(formID).Dispatch(r, job)
	return err
}

func limit(r *web.Request, g *pizza.Guest) error {
	_, err := rate.Attempt(r, "order:"+g.ID, guestLimit)
	if err == nil {
		_, err = rate.Attempt(r, "order-ip:"+r.IPNetwork(), ipLimit)
	}
	if tooMany, ok := errors.AsType[*rate.TooManyAttemptsError](err); ok {
		return tooMany.On("pizza", "Slow down. You can order again in :seconds seconds.")
	}
	return err
}
