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
	ID          int64      `json:"id"`
	GuestID     string     `json:"guest_id"`
	GuestName   string     `json:"guest_name"`
	Pizza       string     `json:"pizza"`
	PizzaName   string     `json:"pizza_name"`
	Cents       int64      `json:"cents"`
	Status      string     `json:"status"`
	House       int64      `json:"house"`
	CookName    string     `json:"cook_name" db:",default"`
	DriverName  string     `json:"driver_name" db:",default"`
	Rating      int64      `json:"rating" db:",default"`
	RunID       string     `json:"run_id" db:",default"`
	ReceiptAt   *time.Time `json:"receipt_at"`
	DeliveredAt *time.Time `json:"delivered_at"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

// Age is how long the order has waited in its current status.
func (o Order) Age() time.Duration {
	return time.Since(o.UpdatedAt).Truncate(time.Second)
}
