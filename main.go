// Command pizza is JetStream Pizza, a pizza store game that shows every
// part of laravel-nats: workflows, the queue, the cache, sessions, feature
// flags, events, the outbox, and request and reply.
package main

import (
	"embed"
	"io/fs"

	laravel "go.laravel.com"

	"github.com/danielmichaels/laravel-nats-pizza/bootstrap"
)

//go:embed all:public
var public embed.FS

func main() {
	bootstrap.Public, _ = fs.Sub(public, "public")
	laravel.Run(bootstrap.Options())
}
