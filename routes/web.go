package routes

import (
	"net/http"

	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	"github.com/danielmichaels/laravel-nats-pizza/handlers"
)

func Web(route *routing.Router, cfg *config.Config) {
	route.Get("/", handlers.Board)
	route.Get("/order", handlers.Customer)
	route.Post("/order", handlers.Place)
	route.Get("/kitchen", handlers.Kitchen)
	route.Post("/kitchen/{order}", handlers.Accept)
	route.Get("/drive", handlers.Drive)
	route.Post("/drive/{order}", handlers.ClaimDelivery)
	route.Get("/orders/{order}", handlers.Order)
	route.Post("/orders/{order}/rating", handlers.Rate)
	route.Get("/stats", handlers.Stats)
	route.Get("/stream", handlers.Stream)
	route.Post("/presence/leave", handlers.Leave)

	route.Fallback(func(*web.Request) *web.Response {
		return web.Abort(http.StatusNotFound)
	})
}
