package migrations

import (
	"context"

	"go.laravel.com/db"
	"go.laravel.com/queue"
	"go.laravel.com/schema"
	"go.laravel.com/workflow"
)

var All = []db.Migration{
	{Name: "0001_01_01_000002_create_jobs_table", Run: queue.CreateTables},
	{Name: "2026_12_17_000000_create_workflow_tables", Run: workflow.CreateTables},
	{Name: "2026_12_17_000001_create_orders_table", Run: createOrdersTable},
	{Name: "2026_12_18_000001_index_order_forms_and_deliveries", Run: indexOrders},
	{Name: "2026_12_19_000001_add_receipt_text", Run: func(ctx context.Context) error {
		return schema.Alter(ctx, "orders", func(table *schema.Blueprint) { table.Text("receipt_text").Nullable() })
	}},
	{Name: "2026_12_21_000001_add_receipt_delivery", Run: func(ctx context.Context) error {
		return schema.Alter(ctx, "orders", func(table *schema.Blueprint) {
			table.Integer("receipt_event_seq").Default(0)
			table.Integer("receipt_delivery").Default(0)
		})
	}},
	{Name: "2026_12_22_000001_add_order_courier", Run: func(ctx context.Context) error {
		return schema.Alter(ctx, "orders", func(table *schema.Blueprint) {
			table.String("courier").Default("")
			table.Integer("courier_cents").Default(0)
		})
	}},
	{Name: "2026_12_30_000001_add_order_bake_seconds", Run: func(ctx context.Context) error {
		return schema.Alter(ctx, "orders", func(table *schema.Blueprint) { table.Integer("bake_seconds").Default(0) })
	}},
	{Name: "2026_12_30_000002_create_tips_table", Run: func(ctx context.Context) error {
		return schema.Create(ctx, "tips", func(table *schema.Blueprint) {
			table.ID()
			table.BigInteger("order_id")
			table.String("job")
			table.String("reason")
			table.String("guest_id").Index()
			table.String("guest_name")
			table.Integer("cents")
			table.Unique("order_id", "job", "reason")
		})
	}},
}

func createOrdersTable(ctx context.Context) error {
	return schema.Create(ctx, "orders", func(table *schema.Blueprint) {
		table.ID()
		table.String("guest_id").Index()
		table.String("guest_name")
		table.String("pizza")
		table.String("pizza_name")
		table.Integer("cents")
		table.Integer("pizza_cents").Default(0)
		table.Integer("surcharge_cents").Default(0)
		table.Integer("delivery_cents").Default(0)
		table.String("status").Index()
		table.Integer("house")
		table.String("cook_name").Default("")
		table.String("driver_name").Default("")
		table.Integer("rating").Default(0)
		table.String("run_id").Default("")
		table.Timestamp("receipt_at").Nullable()
		table.Timestamp("delivered_at").Nullable()
		table.Timestamps()
	})
}

func indexOrders(ctx context.Context) error {
	return schema.Alter(ctx, "orders", func(table *schema.Blueprint) {
		table.String("form_id").Nullable().Unique()
		table.Index("status", "delivered_at", "id")
	})
}
