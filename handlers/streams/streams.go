package streams

import (
	"net/http"

	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/live"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

type page struct {
	Page  string `json:"page"`
	Order int64  `json:"order"`
}

func Show(r *web.Request) *web.Response {
	q, err := r.Query[page]()
	if err != nil {
		return web.Fail(err)
	}
	switch {
	case q.Page == "store", q.Page == "stats":
		return live.Stream(r, q.Page, 0)
	case q.Page == "run" && q.Order > 0:
		return live.Stream(r, q.Page, q.Order)
	}
	return web.Abort(http.StatusBadRequest)
}

type closedStream struct {
	Conn string `json:"conn"`
}

// Destroy ends the stream of a page that closed or moved on.
func Destroy(r *web.Request) *web.Response {
	form, err := r.Bind[closedStream]()
	if err != nil {
		return web.Fail(err)
	}
	live.Stop(pizza.GuestOf(r), form.Conn)
	return web.NoContent()
}
