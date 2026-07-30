package processing

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"teste-tecnico-cadmus/internal/idempotency"
	"teste-tecnico-cadmus/internal/payment"
)

type StateStore interface {
	Get(ctx context.Context, transactionID string) (payment.Snapshot, error)
	Save(ctx context.Context, snapshot payment.Snapshot) error
}

type MemoryStateStore struct {
	mu   sync.Mutex
	data map[string]payment.Snapshot
}

func NewMemoryStateStore() *MemoryStateStore {
	return &MemoryStateStore{data: make(map[string]payment.Snapshot)}
}

func (s *MemoryStateStore) Get(_ context.Context, transactionID string) (payment.Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data[transactionID], nil // zero value se ausente: StatusNone
}

func (s *MemoryStateStore) Save(_ context.Context, snapshot payment.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[snapshot.TransactionID] = snapshot
	return nil
}

type Ack int

const (

	AckCommit Ack = iota
	AckDLQ
	AckRetry
)


var ErrIllegalTransition = errors.New("transicao ilegal")

type Processor struct {
	barrier idempotency.Barrier
	store   StateStore
}

func NewProcessor(barrier idempotency.Barrier, store StateStore) *Processor {
	return &Processor{barrier: barrier, store: store}
}

func (p *Processor) Process(ctx context.Context, event payment.Event) (Ack, error) {
	firstSeen, err := p.barrier.MarkIfAbsent(ctx, event.EventID)
	if err != nil {
		return AckRetry, err
	}
	if !firstSeen {

		return AckCommit, nil
	}

	snapshot, err := p.store.Get(ctx, event.TransactionID)
	if err != nil {
		return AckRetry, err
	}

	decision := payment.Decide(snapshot, event)
	switch decision.Outcome {
	case payment.OutcomeApply:
		if err := p.store.Save(ctx, decision.Snapshot); err != nil {
			return AckRetry, err
		}
		return AckCommit, nil
	case payment.OutcomeStale:
		return AckCommit, nil
	default: 
		return AckDLQ, fmt.Errorf("%w: %s", ErrIllegalTransition, decision.Reason)
	}
}
