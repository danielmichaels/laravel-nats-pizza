package sources

import (
	"net/http"

	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/views"
)

func Show(r *web.Request) *web.Response {
	html, err := views.SourceHTML(r.PathValue("example"))
	if err != nil {
		return web.Fail(err)
	}
	if html == "" {
		return web.Abort(http.StatusNotFound)
	}
	return web.HTML(html)
}
