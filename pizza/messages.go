package pizza

import "fmt"

// The subjects that the store sends on. Any NATS client can read them:
//
//	nats sub 'pizza.>'
const (
	SubjectPlaced    = "pizza.orders.placed"
	SubjectDelivered = "pizza.orders.delivered"
	SubjectChanged   = "pizza.orders.changed"
	SubjectLocation  = "pizza.drivers.location"
	SubjectQuote     = "pizza.pricing.quote"
	SubjectRefused   = "pizza.couriers.{courier}.refused"
	SubjectSpent     = "pizza.till.spent"
	SubjectTips      = "pizza.tips.earned"
	SubjectPaid      = "pizza.tips.paid"
)

// EventsSubjects are the subjects that the events stream stores.
var EventsSubjects = []string{SubjectPlaced, SubjectDelivered, SubjectTips}

// OrderPlaced is stored, so the receipt printer gets it even when it is
// down. The outbox commits it with the order. The order ID can name the
// message, because the order's unique form ID stops a retry from saving a
// second order. Without that reference, a retry would get a new ID.
type OrderPlaced struct {
	OrderID int64  `json:"order_id"`
	Pizza   string `json:"pizza"`
	Guest   string `json:"guest"`
	Quote
}

func (OrderPlaced) PublishDurableOn() string { return SubjectPlaced }

func (e OrderPlaced) MessageID() string { return fmt.Sprintf("order-placed-%d", e.OrderID) }

// OrderDelivered is stored, so the stats replay every delivery and each
// courier frees its driver even after a restart.
type OrderDelivered struct {
	OrderID int64   `json:"order_id"`
	Driver  string  `json:"driver"`
	Seconds float64 `json:"seconds"`
	// Courier frees its driver when the order arrives. CourierCents is what
	// it charged the store, and GuestCents what the guest paid for delivery.
	Courier      string `json:"courier,omitempty"`
	CourierCents int64  `json:"courier_cents,omitempty"`
	GuestCents   int64  `json:"guest_cents,omitempty"`
}

func (OrderDelivered) PublishDurableOn() string { return SubjectDelivered }

func (e OrderDelivered) MessageID() string { return fmt.Sprintf("order-delivered-%d", e.OrderID) }

// An order pays tips at the door, and again when its customer gives four or
// five stars.
const (
	TipsForDelivery = "delivery"
	TipsForRating   = "rating"
)

// TipsEarned is stored, because a lost tip would leave a guest short. The
// tips subscriber saves them, then publishes the same event on SubjectPaid
// for the open pages.
type TipsEarned struct {
	OrderID int64  `json:"order_id"`
	For     string `json:"for"`
	Tips    []Tip  `json:"tips"`
}

// Tip is one worker's share. Job is "cook" or "driver".
type Tip struct {
	Job     string `json:"job"`
	GuestID string `json:"guest_id"`
	Name    string `json:"name"`
	Cents   int64  `json:"cents"`
}

func (TipsEarned) PublishDurableOn() string { return SubjectTips }

func (e TipsEarned) MessageID() string { return fmt.Sprintf("tips-%d-%s", e.OrderID, e.For) }

// OrderChanged tells open pages that an order moved. A page that misses it
// catches up on its next refresh, so a core publish is enough.
type OrderChanged struct {
	OrderID int64  `json:"order_id"`
	Status  string `json:"status"`
}

func (OrderChanged) PublishOn() string { return SubjectChanged }

// CourierRefused says that a full courier turned an order away. A courier is
// another company, so it publishes a message, and only the store dispatches
// it as a Laravel event. Its nats tag fills SubjectRefused.
type CourierRefused struct {
	Courier string `json:"courier" nats:"courier"`
}

// Location is where a driver is, published each second of the drive.
type Location struct {
	OrderID int64   `json:"order_id"`
	Driver  string  `json:"driver"`
	House   int     `json:"house"`
	X       float64 `json:"x"`
	Y       float64 `json:"y"`
}

// QuoteRequest asks the pricing service for the price of a pizza sent to
// a house.
type QuoteRequest struct {
	Pizza string `json:"pizza"`
	Cents int64  `json:"cents"`
	House int    `json:"house"`
}

// PricingHeader is on each quote reply. Its value is PricingMenu or
// PricingBusy.
const (
	PricingHeader = "X-Pizza-Pricing"
	PricingMenu   = "menu"
	PricingBusy   = "busy"
)

// Quote is an order's price. Cents is the total.
type Quote struct {
	Cents     int64  `json:"cents"`
	Pizza     int64  `json:"pizza_cents"`
	Surcharge int64  `json:"surcharge_cents"`
	Delivery  int64  `json:"delivery_cents"`
	Note      string `json:"note,omitempty"`
	// Courier quoted Delivery at checkout. The kitchen books when the
	// pizza is ready, maybe from another courier at another price.
	Courier string `json:"courier,omitempty"`
}
