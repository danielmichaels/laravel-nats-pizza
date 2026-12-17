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
)

// EventsSubjects are the subjects that the events stream stores.
var EventsSubjects = []string{SubjectPlaced, SubjectDelivered}

// OrderPlaced is stored, so the receipt printer gets it even when it is
// down. The outbox commits it with the order.
type OrderPlaced struct {
	OrderID int64  `json:"order_id"`
	Pizza   string `json:"pizza"`
	Guest   string `json:"guest"`
	Cents   int64  `json:"cents"`
}

func (OrderPlaced) PublishDurableOn() string { return SubjectPlaced }

func (e OrderPlaced) PublishID() string { return fmt.Sprintf("order-placed-%d", e.OrderID) }

// OrderDelivered is stored, so the stats replay every delivery.
type OrderDelivered struct {
	OrderID int64   `json:"order_id"`
	Driver  string  `json:"driver"`
	Seconds float64 `json:"seconds"`
}

func (OrderDelivered) PublishDurableOn() string { return SubjectDelivered }

func (e OrderDelivered) PublishID() string { return fmt.Sprintf("order-delivered-%d", e.OrderID) }

// OrderChanged tells open pages that an order moved. A page that misses it
// catches up on its next refresh, so a core publish is enough.
type OrderChanged struct {
	OrderID int64  `json:"order_id"`
	Status  string `json:"status"`
}

func (OrderChanged) PublishOn() string { return SubjectChanged }

// Location is where a driver is, published each second of the drive.
type Location struct {
	OrderID int64   `json:"order_id"`
	Driver  string  `json:"driver"`
	House   int     `json:"house"`
	X       float64 `json:"x"`
	Y       float64 `json:"y"`
}

// QuoteRequest asks the pricing service for the price of a pizza.
type QuoteRequest struct {
	Pizza string `json:"pizza"`
	Cents int64  `json:"cents"`
}

type QuoteReply struct {
	Cents int64  `json:"cents"`
	Note  string `json:"note"`
}
