package pizza

import (
	"context"
	"time"

	"go.laravel.com/cache"
	"go.laravel.com/date"
)

// Rush is a lunch or dinner rush. Until it ends, delivery costs the guest
// RushSurge more.
type Rush struct {
	Name  string    `json:"name"`
	Until time.Time `json:"until"`
}

// RushKey holds the rush in the cache for as long as it lasts.
const RushKey = "rush"

// DeclareRush starts a rush that ends on its own.
func DeclareRush(ctx context.Context, name string, length time.Duration) error {
	return cache.Put(ctx, RushKey, Rush{Name: name, Until: date.Now(ctx).Add(length).Truncate(time.Second)}, length)
}

// CurrentRush is the rush that is on, or nil.
func CurrentRush(ctx context.Context) (*Rush, error) {
	r, found, err := cache.Get[Rush](ctx, RushKey)
	if err != nil || !found || !date.Now(ctx).Before(r.Until) {
		return nil, err
	}
	return &r, nil
}
