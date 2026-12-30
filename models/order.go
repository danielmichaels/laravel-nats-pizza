package models

import "time"

const (
	Waiting    = "waiting"
	Baking     = "baking"
	Ready      = "ready"
	Delivering = "delivering"
	Delivered  = "delivered"
)

type Order struct {
	FormID    *string `json:"-"`
	ID        int64   `json:"id"`
	GuestID   string  `json:"guest_id"`
	GuestName string  `json:"guest_name"`
	Pizza     string  `json:"pizza"`
	PizzaName string  `json:"pizza_name"`
	Cents     int64   `json:"cents"`
	// Cents is the total: the pizza, the busy kitchen surcharge, and the
	// delivery fee.
	PizzaCents     int64  `json:"pizza_cents" db:",default"`
	SurchargeCents int64  `json:"surcharge_cents" db:",default"`
	DeliveryCents  int64  `json:"delivery_cents" db:",default"`
	Status         string `json:"status"`
	House          int64  `json:"house"`
	CookName       string `json:"cook_name" db:",default"`
	DriverName     string `json:"driver_name" db:",default"`
	// Courier is the company that delivers, and CourierCents what it
	// charged when the kitchen booked it.
	Courier      string     `json:"courier" db:",default"`
	CourierCents int64      `json:"courier_cents" db:",default"`
	Rating       int64      `json:"rating" db:",default"`
	BakeSeconds  int64      `json:"bake_seconds" db:",default"`
	RunID        string     `json:"run_id" db:",default"`
	ReceiptAt    *time.Time `json:"receipt_at"`
	ReceiptText  *string    `json:"-"`
	// ReceiptEventSeq and ReceiptDelivery are the stream sequence of the
	// OrderPlaced event and its delivery that queued the receipt.
	ReceiptEventSeq int64      `json:"receipt_event_seq" db:",default"`
	ReceiptDelivery int64      `json:"receipt_delivery" db:",default"`
	DeliveredAt     *time.Time `json:"delivered_at"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

// Age is how long the order has waited in its current status.
func (o Order) Age() time.Duration {
	return time.Since(o.UpdatedAt).Truncate(time.Second)
}
