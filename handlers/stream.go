package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/a-h/templ"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nuid"
	"go.laravel.com/model"
	"go.laravel.com/web"

	laravelnats "github.com/danielmichaels/laravel-nats"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

const (
	rowsPerSecond = 25
	rowsKept      = 80
)

// rowIDs numbers wire rows across streams, since a page keeps its rows
// when the next page's stream starts.
var rowIDs atomic.Int64

// streams are the open streams by connection ID, so a page that closes
// can stop its stream even when a proxy keeps the connection open.
var streams sync.Map

type openStream struct {
	guest string
	stop  chan struct{}
}

// Leave stops the guest's stream with the connection ID. Pages send it
// when they close or navigate away.
func Leave(r *web.Request) *web.Response {
	conn := r.FormValue("conn")
	if s, ok := streams.Load(conn); ok && s.(openStream).guest == pizza.GuestOf(r).ID {
		if _, ok := streams.LoadAndDelete(conn); ok {
			close(s.(openStream).stop)
		}
	}
	return web.NoContent()
}

// Stream keeps a page live over SSE. It reads every NATS message on the
// server, prepends the safe ones to the wire, moves the cars on the map,
// and patches the page's live part when an order changes.
func Stream(r *web.Request) *web.Response {
	nc, err := laravelnats.Connection(r)
	if err != nil {
		return web.Fail(err)
	}
	page := r.URL.Query().Get("page")
	orderID, _ := strconv.ParseInt(r.URL.Query().Get("order"), 10, 64)
	msgs := make(chan *nats.Msg, 1024)
	sub, err := nc.ChanSubscribe(">", msgs)
	if err != nil {
		return web.Fail(err)
	}
	presence, err := pizza.PresenceBucket(r, nc)
	if err != nil {
		sub.Unsubscribe()
		return web.Fail(err)
	}
	g := pizza.GuestOf(r)
	me := pizza.Presence{
		Conn: nuid.Next(), GuestID: g.ID, Name: g.Name, Page: page,
		Device: pizza.Device(r.UserAgent()), Since: time.Now(),
	}

	return web.EventStream{
		WithoutEndEvent: true,
		Stream: func(send func(web.Event) error) error {
			defer sub.Unsubscribe()
			stop := make(chan struct{})
			streams.Store(me.Conn, openStream{guest: g.ID, stop: stop})
			defer streams.Delete(me.Conn)
			if err := pizza.Announce(r, presence, me); err != nil {
				return err
			}
			defer func() {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_ = presence.Delete(ctx, me.Conn)
			}()
			// The stats page watches who is online.
			online := pizza.Online{}
			var updates <-chan jetstream.KeyValueEntry
			if page == "stats" {
				watcher, err := presence.WatchAll(r)
				if err != nil {
					return err
				}
				defer watcher.Stop()
				updates = watcher.Updates()
			}
			beat := time.Now()
			patch := func(c templ.Component, selector, mode string) error {
				html, err := views.Fragment(r, c)
				if err != nil {
					return err
				}
				return send(patchEvent(html, selector, mode))
			}
			if err := patch(views.WireStatus(true), "", ""); err != nil {
				return err
			}
			if err := patch(views.StreamConn(me.Conn), "", ""); err != nil {
				return err
			}

			cars := map[int64]views.Car{}
			seen := map[int64]time.Time{}
			tick := time.NewTicker(time.Second)
			defer tick.Stop()
			dirty, mapDirty := true, false
			last := time.Now()
			perSecond, shown, rows := 0, 0, 0

			for {
				select {
				case <-r.Done():
					return nil
				case <-stop:
					return nil
				case m := <-msgs:
					perSecond++
					switch m.Subject {
					case pizza.SubjectChanged:
						dirty = true
						var e pizza.OrderChanged
						if json.Unmarshal(m.Data, &e) == nil && e.Status == models.Delivered {
							delete(cars, e.OrderID)
							delete(seen, e.OrderID)
							mapDirty = true
						}
					case pizza.SubjectLocation:
						var l pizza.Location
						if json.Unmarshal(m.Data, &l) == nil {
							cars[l.OrderID] = views.Car{OrderID: l.OrderID, Driver: l.Driver, X: l.X, Y: l.Y, House: l.House}
							seen[l.OrderID] = time.Now()
							mapDirty = true
						}
					}
					if shown >= rowsPerSecond {
						continue
					}
					row, ok := wireRow(m)
					if !ok {
						continue
					}
					shown++
					rows++
					row.ID = rowIDs.Add(1)
					if err := patch(views.WireRow(row), "#wire-rows", "prepend"); err != nil {
						return err
					}
				case e := <-updates:
					if online.Apply(e) {
						dirty = true
					}
				case <-tick.C:
					if time.Since(beat) >= pizza.PresenceBeat {
						if err := pizza.Announce(r, presence, me); err != nil {
							return err
						}
						beat = time.Now()
					}
					if online.Prune() {
						dirty = true
					}
					if err := patch(views.WireRate(perSecond), "", ""); err != nil {
						return err
					}
					if shown > 0 && rows > rowsKept {
						if err := send(patchEvent("", fmt.Sprintf("#wire-rows > .row:nth-child(n+%d)", rowsKept+1), "remove")); err != nil {
							return err
						}
					}
					perSecond, shown = 0, 0
					for id, t := range seen {
						if time.Since(t) > 3*time.Second {
							delete(cars, id)
							delete(seen, id)
							mapDirty = true
						}
					}
					if page == "board" && mapDirty {
						list := make([]views.Car, 0, len(cars))
						for _, c := range cars {
							list = append(list, c)
						}
						slices.SortFunc(list, func(a, b views.Car) int { return int(a.OrderID - b.OrderID) })
						if err := patch(views.Map(list), "", ""); err != nil {
							return err
						}
						mapDirty = false
					}
					if dirty || time.Since(last) >= 5*time.Second {
						c, err := live(r, page, orderID, online)
						if err != nil {
							return err
						}
						if c != nil {
							if err := patch(c, "", ""); err != nil {
								return err
							}
						}
						dirty, last = false, time.Now()
					}
				}
			}
		},
	}.Response()
}

// live is the part of the page that changes with the orders.
func live(r *web.Request, page string, orderID int64, online pizza.Online) (templ.Component, error) {
	switch page {
	case "stats":
		b, err := board(r)
		return views.StatsLive(b, online.List()), err
	case "board":
		b, err := board(r)
		return views.BoardLive(b), err
	case "order":
		orders, err := guestOrders(r, pizza.GuestOf(r))
		return views.CustomerLive(orders), err
	case "kitchen":
		orders, err := kitchenOrders(r)
		return views.KitchenLive(orders), err
	case "drive":
		orders, err := driveOrders(r)
		return views.DriveLive(orders), err
	case "run":
		order, err := model.Find[models.Order](r, orderID)
		if err != nil {
			return nil, nil
		}
		run, found, err := runOf(r, order)
		return views.RunLive(order, run, found), err
	}
	return nil, nil
}

// patchEvent is a Datastar patch-elements event. Each line of the HTML
// goes on its own elements data line.
func patchEvent(html, selector, mode string) web.Event {
	var lines []string
	if selector != "" {
		lines = append(lines, "selector "+selector)
	}
	if mode != "" {
		lines = append(lines, "mode "+mode)
	}
	if html != "" {
		for _, line := range strings.Split(html, "\n") {
			lines = append(lines, "elements "+line)
		}
	}
	return web.Event{Name: "datastar-patch-elements", Data: strings.Join(lines, "\n")}
}
