package storefront

import (
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/live"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

func Show(r *web.Request) *web.Response {
	menu, err := pizza.MenuFor(r, pizza.GuestOf(r))
	if err != nil {
		return web.Fail(err)
	}
	board, err := live.Board(r)
	if err != nil {
		return web.Fail(err)
	}
	return views.Render(r, views.LinePage(menu, board))
}
