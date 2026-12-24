package stats

import (
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/live"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

func Show(r *web.Request) *web.Response {
	board, err := live.Board(r)
	if err != nil {
		return web.Fail(err)
	}
	return views.Render(r, views.StatsPage(board))
}
