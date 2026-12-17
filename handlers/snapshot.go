package handlers

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/danielmichaels/laravel-nats-pizza/views"
)

// Page reads can be one second behind when there are no streams listening
// for changes. Never use these snapshots to decide whether to accept a write.
var boards snapshot[views.Board]

// A single caller refreshes an expired snapshot. Published values and their
// slices are immutable. Errors (including request cancellation) aren't cached.
type snapshot[T any] struct {
	mu    sync.Mutex
	dirty atomic.Bool
	value T
	until time.Time
}

func (s *snapshot[T]) get(ctx context.Context, load func(context.Context) (T, error)) (T, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dirty.Swap(false) && time.Now().Before(s.until) {
		return s.value, nil
	}
	s.until = time.Time{}
	v, err := load(ctx)
	if err == nil {
		s.value = v
		s.until = time.Now().Add(time.Second)
	}
	return v, err
}

func (s *snapshot[T]) invalidate() {
	// The feed must never wait for a database or KV read.
	s.dirty.Store(true)
}

func board(ctx context.Context) (views.Board, error) { return boards.get(ctx, loadBoard) }
