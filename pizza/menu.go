// Package pizza runs the store: the menu, the guests, the orders, and the
// workflow that takes each order from the oven to the door.
package pizza

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"math/rand/v2"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/feature"
	"go.laravel.com/lottery"
	"go.laravel.com/web"
)

type Pizza struct {
	Slug      string `json:"slug"`
	Name      string `json:"name"`
	Cents     int64  `json:"cents"`
	Pineapple bool   `json:"pineapple"`
}

var menu = []Pizza{
	{Slug: "margherita", Name: "Margherita", Cents: 1490},
	{Slug: "pepperoni", Name: "Pepperoni", Cents: 1690},
	{Slug: "hawaiian", Name: "Hawaiian", Cents: 1690, Pineapple: true},
	{Slug: "meat-lovers", Name: "Meat lovers", Cents: 1990},
	{Slug: "veggie", Name: "Garden veggie", Cents: 1590},
}

// Menu is the whole menu, kept in the cache.
func Menu(ctx context.Context) ([]Pizza, error) {
	return cache.Remember(ctx, "menu", 10*time.Minute, func(ctx context.Context) ([]Pizza, error) {
		return menu, nil
	})
}

// MenuFor is the menu that the guest sees. The pineapple flag hides the
// Hawaiian from about half of the guests.
func MenuFor(ctx context.Context, g *Guest) ([]Pizza, error) {
	all, err := Menu(ctx)
	if err != nil {
		return nil, err
	}
	pineapple, err := feature.For(g).Active(ctx, Pineapple)
	if err != nil {
		return nil, err
	}
	var shown []Pizza
	for _, p := range all {
		if !p.Pineapple || pineapple {
			shown = append(shown, p)
		}
	}
	return shown, nil
}

// Find is the pizza on the guest's menu with the slug.
func Find(ctx context.Context, g *Guest, slug string) (Pizza, bool, error) {
	shown, err := MenuFor(ctx, g)
	if err != nil {
		return Pizza{}, false, err
	}
	for _, p := range shown {
		if p.Slug == slug {
			return p, true, nil
		}
	}
	return Pizza{}, false, nil
}

var Pineapple = feature.Define("pineapple", func(ctx context.Context, g *Guest) (bool, error) {
	return lottery.Odds(1, 2).Draw(ctx), nil
})

var Features = []feature.Definition{Pineapple}

// BotID is the guest ID of every order that a bot places.
const BotID = "bot"

// Guest is a visitor. Visitors have no account: the session keeps a
// generated name.
type Guest struct {
	ID   string
	Name string
}

func (g *Guest) FeatureScope() string { return feature.KeyOf("Guest", g.ID) }

// GuestOf is the request's guest. A new visitor gets a new name.
func GuestOf(r *web.Request) *Guest {
	s := r.Session()
	id, _ := s.Get("guest_id").(string)
	name, _ := s.Get("guest_name").(string)
	if id == "" || name == "" {
		b := make([]byte, 8)
		_, _ = crand.Read(b)
		id, name = hex.EncodeToString(b), Name()
		s.Put("guest_id", id)
		s.Put("guest_name", name)
	}
	return &Guest{ID: id, Name: name}
}

var (
	flavours = []string{"Cheesy", "Saucy", "Spicy", "Smoky", "Crispy", "Garlicky", "Tangy", "Toasty", "Zesty", "Doughy"}
	toppings = []string{"Basil", "Olive", "Anchovy", "Pepperoni", "Mushroom", "Oregano", "Jalapeño", "Crust", "Onion", "Capsicum"}
)

// Name is a random guest name, such as "Cheesy Anchovy".
func Name() string {
	return flavours[rand.IntN(len(flavours))] + " " + toppings[rand.IntN(len(toppings))]
}
