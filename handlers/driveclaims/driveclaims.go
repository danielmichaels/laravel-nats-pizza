package driveclaims

import (
	"fmt"

	"go.laravel.com/model"
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

func Store(r *web.Request) *web.Response {
	order, err := model.FromRoute[models.Order](r)
	if err != nil {
		return web.Fail(err)
	}
	worker, err := pizza.TippedWorker(r, pizza.GuestOf(r), order)
	if err != nil {
		return web.Fail(err)
	}
	claimed, err := pizza.Claim(r, pizza.DriverToken(order.ID), worker)
	if err != nil {
		return web.Fail(err)
	}
	if !claimed {
		return web.Invalid("order", fmt.Sprintf("Someone else took order #%d.", order.ID))
	}
	return web.Back().With("status", fmt.Sprintf("It's yours. Order #%d leaves now. %s", order.ID, worker.Note()))
}
