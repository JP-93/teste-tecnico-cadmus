package processing

import (
	"context"
	"testing"

	"teste-tecnico-cadmus/internal/idempotency"
	"teste-tecnico-cadmus/internal/payment"
)

type countingStore struct {
	*MemoryStateStore
	saves int
}

func (s *countingStore) Save(ctx context.Context, snap payment.Snapshot) error {
	s.saves++
	return s.MemoryStateStore.Save(ctx, snap)
}

func TestProcessor_Redelivery_DoesNotCorruptState(t *testing.T) {
	store := &countingStore{MemoryStateStore: NewMemoryStateStore()}
	p := NewProcessor(idempotency.NewMemoryBarrier(), store)
	ctx := context.Background()

	event := payment.Event{EventID: "evt-1", TransactionID: "tx-1", Type: payment.EventCreated, Sequence: 1}

	ack, err := p.Process(ctx, event)
	if err != nil {
		t.Fatalf("unexpected error on first delivery: %v", err)
	}
	if ack != AckCommit {
		t.Fatalf("first delivery: Ack = %v, want AckCommit", ack)
	}


	ack, err = p.Process(ctx, event)
	if err != nil {
		t.Fatalf("unexpected error on redelivery: %v", err)
	}
	if ack != AckCommit {
		t.Fatalf("redelivery: Ack = %v, want AckCommit", ack)
	}

	if store.saves != 1 {
		t.Fatalf("Save foi chamado %d vezes, esperava exatamente 1 (redelivery nao deveria reaplicar)", store.saves)
	}

	got, _ := store.Get(ctx, "tx-1")
	want := payment.Snapshot{TransactionID: "tx-1", Status: payment.StatusCreated, LastSequence: 1}
	if got != want {
		t.Fatalf("estado final = %+v, want %+v", got, want)
	}
}

func TestProcessor_IllegalTransition_GoesToDLQ_StoreUntouched(t *testing.T) {
	store := NewMemoryStateStore()
	p := NewProcessor(idempotency.NewMemoryBarrier(), store)
	ctx := context.Background()

	event := payment.Event{EventID: "evt-1", TransactionID: "tx-1", Type: payment.EventSettled, Sequence: 1}

	ack, err := p.Process(ctx, event)
	if ack != AckDLQ {
		t.Fatalf("Ack = %v, want AckDLQ", ack)
	}
	if err == nil {
		t.Fatalf("esperava um erro descrevendo a transicao ilegal, veio nil")
	}

	got, _ := store.Get(ctx, "tx-1")
	if got != (payment.Snapshot{}) {
		t.Fatalf("store deveria permanecer intocado apos evento ilegal, got %+v", got)
	}
}

func TestProcessor_StaleEvent_CommitsWithoutReapplying(t *testing.T) {
	store := NewMemoryStateStore()
	p := NewProcessor(idempotency.NewMemoryBarrier(), store)
	ctx := context.Background()

	first := payment.Event{EventID: "evt-1", TransactionID: "tx-1", Type: payment.EventCreated, Sequence: 5}
	if ack, err := p.Process(ctx, first); err != nil || ack != AckCommit {
		t.Fatalf("setup: ack=%v err=%v", ack, err)
	}

	late := payment.Event{EventID: "evt-0-late", TransactionID: "tx-1", Type: payment.EventCreated, Sequence: 3}
	ack, err := p.Process(ctx, late)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ack != AckCommit {
		t.Fatalf("Ack = %v, want AckCommit (stale deve commitar o offset, nunca reprocessar)", ack)
	}

	got, _ := store.Get(ctx, "tx-1")
	want := payment.Snapshot{TransactionID: "tx-1", Status: payment.StatusCreated, LastSequence: 5}
	if got != want {
		t.Fatalf("evento atrasado nao deveria alterar o estado: got %+v want %+v", got, want)
	}
}
