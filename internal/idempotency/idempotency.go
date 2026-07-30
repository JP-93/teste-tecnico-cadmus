package idempotency

import (
	"context"
	"sync"
)

type Barrier interface {
	MarkIfAbsent(ctx context.Context, eventID string) (firstSeen bool, err error)
}

type MemoryBarrier struct {
	mu   sync.Mutex
	seen map[string]struct{}
}

func NewMemoryBarrier() *MemoryBarrier {
	return &MemoryBarrier{seen: make(map[string]struct{})}
}

func (b *MemoryBarrier) MarkIfAbsent(_ context.Context, eventID string) (bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.seen[eventID]; exists {
		return false, nil
	}
	b.seen[eventID] = struct{}{}
	return true, nil
}