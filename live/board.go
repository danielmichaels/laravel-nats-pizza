// Package live keeps open pages up to date. It shares one board and one feed
// of NATS messages between every visitor.
package live

import (
	"context"
	"slices"

	"go.laravel.com/model"

	"github.com/danielmichaels/laravel-nats-pizza/models"
	"github.com/danielmichaels/laravel-nats-pizza/pizza"
	"github.com/danielmichaels/laravel-nats-pizza/views"
)

const recentDeliveries = 50

func loadBoard(ctx context.Context) (views.Board, error) {
	open, err := pizza.OpenOrders().OrderBy("updated_at").OrderBy("id").Get(ctx)
	if err != nil {
		return views.Board{}, err
	}
	recent, err := model.Query[models.Order]().WhereEq("status", models.Delivered).
		OrderByDesc("delivered_at").OrderByDesc("id").Limit(recentDeliveries).Get(ctx)
	if err != nil {
		return views.Board{}, err
	}
	delivered, avg, err := pizza.Stats(ctx)
	if err != nil {
		return views.Board{}, err
	}
	till, err := pizza.TillTotals(ctx)
	if err != nil {
		return views.Board{}, err
	}
	scores, err := pizza.Scores(ctx)
	if err != nil {
		return views.Board{}, err
	}
	upgrades, err := upgradeRows(ctx)
	if err != nil {
		return views.Board{}, err
	}
	couriers, err := courierRows(ctx, open)
	if err != nil {
		return views.Board{}, err
	}
	b := views.Board{Open: len(open), Delivered: delivered, Average: avg, Till: till, Upgrades: upgrades, Scores: scores, Recent: recent, Couriers: couriers, Lanes: []views.Lane{
		{Stage: models.Waiting, Title: "Kitchen", Empty: "No tickets right now."},
		{Stage: models.Baking, Title: "Oven", Empty: "The oven is empty."},
		{Stage: models.Ready, Title: "Ready", Empty: "Nothing to deliver yet."},
		{Stage: models.Delivering, Title: "On the road", Empty: "No drivers out."},
	}}
	lane := map[string]int{models.Waiting: 0, models.Baking: 1, models.Ready: 2, models.Delivering: 3}
	for _, o := range open {
		i := lane[o.Status]
		b.Lanes[i].Orders = append(b.Lanes[i].Orders, o)
	}
	return b.WithSharedViews(), nil
}

func upgradeRows(ctx context.Context) ([]views.UpgradeRow, error) {
	running, err := pizza.Running(ctx)
	if err != nil {
		return nil, err
	}
	rush, err := pizza.CurrentRush(ctx)
	if err != nil {
		return nil, err
	}
	rows := make([]views.UpgradeRow, len(pizza.Upgrades))
	for i, u := range pizza.Upgrades {
		p := running[u.Slug]
		rows[i] = views.UpgradeRow{Upgrade: u, By: p.By, Until: p.Until}
		if u.Slug == pizza.FlashSale && p.By == "" && rush != nil {
			rows[i].Until = rush.Until
		}
	}
	return rows, nil
}

// courierRows lists the couriers, then the store's van, with their totals
// and the drivers that open orders hold now.
func courierRows(ctx context.Context, open []models.Order) ([]views.CourierRow, error) {
	totals, turned, err := pizza.CourierStats(ctx)
	if err != nil {
		return nil, err
	}
	rows := make([]views.CourierRow, 0, len(pizza.Couriers)+1)
	for _, c := range pizza.Couriers {
		rows = append(rows, views.CourierRow{Name: c.Name, Fleet: c.Fleet, Totals: totals[c.Slug], TurnedDown: turned[c.Slug]})
	}
	rows = append(rows, views.CourierRow{Name: pizza.CourierName(pizza.OwnVan), Totals: totals[pizza.OwnVan]})
	for _, o := range open {
		if i := slices.IndexFunc(pizza.Couriers, func(c pizza.Courier) bool { return c.Slug == o.Courier }); i >= 0 {
			rows[i].Busy++
		} else if o.Courier == pizza.OwnVan {
			rows[len(rows)-1].Busy++
		}
	}
	return rows, nil
}
