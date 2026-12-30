// Package demo simulates everyone who is not at the keyboard: the delivery
// companies, the bots that order, cook and drive, and a receipt printer that
// jams. The store never imports it. To build your own app, delete this
// package and the lines that use it, which the README lists.
package demo

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"os"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"go.laravel.com/schedule"

	laravelnats "github.com/danielmichaels/laravel-nats"

	"github.com/danielmichaels/laravel-nats-pizza/pizza"
)

// Configure adds the couriers and the printer jam to the store's services,
// and limits the storage that strangers can fill.
func Configure(cfg *laravelnats.Config) {
	services := slices.Clone(cfg.Services)
	for i := range services {
		if services[i].Name == pizza.StoreService.Name {
			services[i].Middleware = append(slices.Clone(services[i].Middleware), JamPrinter)
		}
	}
	cfg.Services = append(services, CourierServices()...)

	// A full queue silently drops its oldest jobs, and full sessions log
	// visitors out. In your app, limit the NATS account's storage instead.
	cfg.QueueStream.MaxBytes = 64 << 20
	cfg.LocksStream.MaxBytes = 4 << 20
	cfg.CacheStream.MaxBytes = 16 << 20
	cfg.CacheStream.Discard = jetstream.DiscardOld
	cfg.SessionsStream.MaxBytes = 32 << 20
	cfg.SessionsStream.Discard = jetstream.DiscardOld
	cfg.FeaturesStream.MaxBytes = 8 << 20
	cfg.FeaturesStream.Discard = jetstream.DiscardOld
}

// A lock that is not released stops its task until the lock expires. The
// default is 24 hours, so one failed release would stop the bots for a day.
const overlapFor = time.Minute

func Schedule(s *schedule.Schedule) {
	s.Call("send bots", SendBots).EverySecond().OnOneRunner().WithoutOverlappingFor(overlapFor)
	s.Call("bot ratings", RateOrders).EveryFiveSeconds().OnOneRunner().WithoutOverlappingFor(overlapFor)
	s.Call("quiet store", QuietOrder).EveryTwentySeconds().OnOneRunner().WithoutOverlappingFor(overlapFor)
	s.Call("start a rush", StartRush).EveryMinute().OnOneRunner()
	s.Call("rush orders", RushOrder).EverySecond().OnOneRunner().WithoutOverlappingFor(overlapFor).When(InRush)
	// Fly restarts the machine, and start.sh opens an empty store.
	s.Call("nightly reset", func(ctx context.Context) error {
		slog.InfoContext(ctx, "closing the store for the nightly reset")
		os.Exit(0)
		return nil
	}).DailyAt("06:00")
}

// The printer jams on the first delivery of about one order in jamOneIn.
const jamOneIn = 5

var errPrinterJam = errors.New("the receipt printer jammed")

// JamPrinter fails some receipts, so the wire shows JetStream delivering an
// event again. Service middleware runs around every message of the store.
func JamPrinter(ctx context.Context, next func(context.Context) error) error {
	msg, ok := laravelnats.MessageFrom(ctx)
	if ok && msg.Metadata != nil && msg.Metadata.Consumer == pizza.ReceiptsConsumer &&
		msg.Metadata.NumDelivered == 1 && rand.IntN(jamOneIn) == 0 {
		return errPrinterJam
	}
	return next(ctx)
}
