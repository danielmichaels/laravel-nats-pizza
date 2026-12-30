// Command pizza is JetStream Pizza, a pizza store game that shows every
// part of laravel-nats: workflows, the queue, the cache, sessions, feature
// flags, events, the outbox, and request and reply.
package main

import (
	"embed"
	"io/fs"

	laravel "go.laravel.com"

	"github.com/danielmichaels/laravel-nats-pizza/bootstrap"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

//go:embed all:public
var public embed.FS

//go:embed handlers/orders/orders.go pizza/couriers.go pizza/deliver.go pizza/listen.go pizza/messages.go pizza/orders.go pizza/till.go pizza/tips.go demo/couriers.go
var source embed.FS

func main() {
	views.Source = source
	bootstrap.Public, _ = fs.Sub(public, "public")
	laravel.Run(bootstrap.Options())
}
