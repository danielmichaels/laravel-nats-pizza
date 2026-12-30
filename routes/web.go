package routes

import (
	"net/http"

	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/handlers/driveclaims"
	"github.com/danielmichaels/laravel-nats-pizza/handlers/kitchenclaims"
	"github.com/danielmichaels/laravel-nats-pizza/handlers/orders"
	"github.com/danielmichaels/laravel-nats-pizza/handlers/ratings"
	"github.com/danielmichaels/laravel-nats-pizza/handlers/receipts"
	"github.com/danielmichaels/laravel-nats-pizza/handlers/sources"
	"github.com/danielmichaels/laravel-nats-pizza/handlers/stats"
	"github.com/danielmichaels/laravel-nats-pizza/handlers/storefront"
	"github.com/danielmichaels/laravel-nats-pizza/handlers/streams"
	"github.com/danielmichaels/laravel-nats-pizza/handlers/upgrades"
)

func Web(route *routing.Router, cfg *config.Config) {
	route.Get("/", storefront.Show)
	route.Get("/stats", stats.Show)

	route.Post("/orders", orders.Store)
	route.Get("/orders/{order}", orders.Show)
	route.Post("/orders/{order}/kitchen-claim", kitchenclaims.Store)
	route.Post("/orders/{order}/drive-claim", driveclaims.Store)
	route.Post("/orders/{order}/rating", ratings.Store)
	route.Get("/orders/{order}/receipt", receipts.Show)
	route.Post("/upgrades/{upgrade}", upgrades.Store)

	route.Get("/stream", streams.Show)
	route.Delete("/stream", streams.Destroy)
	route.Get("/source/{example}", sources.Show)

	route.Fallback(func(*web.Request) *web.Response {
		return web.Abort(http.StatusNotFound)
	})
}
