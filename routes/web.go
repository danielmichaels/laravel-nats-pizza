package routes

import (
	"net/http"

	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/handlers"
)

func Web(route *routing.Router, cfg *config.Config) {
	route.Get("/", handlers.Store)
	route.Post("/order", handlers.Place)
	route.Post("/kitchen/{order}", handlers.Accept)
	route.Post("/drive/{order}", handlers.ClaimDelivery)
	route.Get("/orders/{order}", handlers.Order)
	route.Get("/orders/{order}/receipt", handlers.Receipt)
	route.Post("/orders/{order}/rating", handlers.Rate)
	route.Get("/source/{example}", handlers.Source)
	route.Get("/stats", handlers.Stats)
	route.Get("/stream", handlers.Stream)
	route.Post("/presence/leave", handlers.Leave)

	route.Fallback(func(*web.Request) *web.Response {
		return web.Abort(http.StatusNotFound)
	})
}
