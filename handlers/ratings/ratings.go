package ratings

import (
	"fmt"
	"net/http"

	"go.laravel.com/model"
	"go.laravel.com/validation"
	"go.laravel.com/validation/rule"
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

type NewRating struct {
	Rating int64 `json:"rating"`
}

func (f *NewRating) Rules() validation.Rules {
	const pick = "Pick one to five stars."
	return validation.For(f, rule.Field(&f.Rating, rule.Required.Message(pick), rule.Between(1, 5).Message(pick)))
}

func Store(r *web.Request) *web.Response {
	order, err := model.FromRoute[models.Order](r)
	if err != nil {
		return web.Fail(err)
	}
	if order.GuestID != pizza.GuestOf(r).ID {
		return web.Abort(http.StatusForbidden)
	}
	form, err := r.Validate[NewRating]()
	if err != nil {
		return web.Fail(err)
	}
	rated, err := pizza.Claim(r, pizza.RatingToken(order.ID), form.Rating)
	if err != nil {
		return web.Fail(err)
	}
	if !rated {
		return web.Invalid("rating", "Too late to rate that one.")
	}
	return web.Back().With("status", fmt.Sprintf("Thanks for the %d stars.", form.Rating))
}
