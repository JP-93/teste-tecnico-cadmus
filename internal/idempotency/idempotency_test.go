package idempotency

import (
	"context"
	"sync"
	"testing"
)

func TestMemoryBarrier_MarkIfAbsent_DuplicateReturnsFalse(t *testing.T) {
	b := NewMemoryBarrier()
	ctx := context.Background()

	first, err := b.MarkIfAbsent(ctx, "evt-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !first {
		t.Fatalf("primeira chamada deveria retornar firstSeen=true")
	}

	second, err := b.MarkIfAbsent(ctx, "evt-1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if second {
		t.Fatalf("segunda chamada com o mesmo EventID deveria retornar firstSeen=false")
	}
}

func TestMemoryBarrier_MarkIfAbsent_DistinctEventsBothFirstSeen(t *testing.T) {
	b := NewMemoryBarrier()
	ctx := context.Background()

	a, _ := b.MarkIfAbsent(ctx, "evt-a")
	c, _ := b.MarkIfAbsent(ctx, "evt-b")
	if !a || !c {
		t.Fatalf("eventos distintos devem ser ambos firstSeen=true, got a=%v b=%v", a, c)
	}
}

// TestMemoryBarrier_Concurrent_OnlyOneWins reproduz a situação real: várias
// goroutines (ex.: réplicas de consumer, ou retries concorrentes) recebem o
// mesmo EventID ao mesmo tempo. Só uma pode vencer a corrida — é essa
// garantia que impede duplicidade de processamento sob concorrência, não
// só em sequência. Rodar com -race é o que prova que não há data race no
// caminho crítico.
func TestMemoryBarrier_Concurrent_OnlyOneWins(t *testing.T) {
	b := NewMemoryBarrier()
	ctx := context.Background()
	const n = 100

	var wins int32
	var mu sync.Mutex
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			firstSeen, err := b.MarkIfAbsent(ctx, "evt-race")
			if err != nil {
				t.Errorf("unexpected error: %v", err)
				return
			}
			if firstSeen {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if wins != 1 {
		t.Fatalf("esperava exatamente 1 goroutine vencendo a corrida, got %d", wins)
	}
}
