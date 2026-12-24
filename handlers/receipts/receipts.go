package receipts

import (
	"net/http"

	"go.laravel.com/model"
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

func Show(r *web.Request) *web.Response {
	order, err := model.FromRoute[models.Order](r)
	if err != nil {
		return web.Fail(err)
	}
	if order.GuestID != pizza.GuestOf(r).ID {
		return web.Abort(http.StatusNotFound)
	}
	return views.Render(r, views.Receipt(order)).WithHeader("Cache-Control", "private, no-store")
}
