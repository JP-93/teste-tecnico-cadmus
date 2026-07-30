package payment

import "testing"

// snap is a tiny helper to build snapshots tersely in table rows.
func snap(status Status, lastSeq int64) Snapshot {
	return Snapshot{TransactionID: "tx-1", Status: status, LastSequence: lastSeq}
}

func evt(t EventType, seq int64) Event {
	return Event{EventID: "e-" + string(rune('0'+seq)), TransactionID: "tx-1", Type: t, Sequence: seq}
}

func TestDecide_TableDriven(t *testing.T) {
	tests := []struct {
		name       string
		snapshot   Snapshot
		event      Event
		wantOut    Outcome
		wantStatus Status // only checked when wantOut == OutcomeApply
		wantSeq    int64  // only checked when wantOut == OutcomeApply
	}{
		{
			name:       "happy path: nova transacao criada",
			snapshot:   Snapshot{TransactionID: "tx-1"}, // zero value: nunca vista
			event:      evt(EventCreated, 1),
			wantOut:    OutcomeApply,
			wantStatus: StatusCreated,
			wantSeq:    1,
		},
		{
			name:       "happy path: criada -> autorizada",
			snapshot:   snap(StatusCreated, 1),
			event:      evt(EventAuthorized, 2),
			wantOut:    OutcomeApply,
			wantStatus: StatusAuthorized,
			wantSeq:    2,
		},
		{
			name:       "happy path: autorizada -> liquidada",
			snapshot:   snap(StatusAuthorized, 2),
			event:      evt(EventSettled, 3),
			wantOut:    OutcomeApply,
			wantStatus: StatusSettled,
			wantSeq:    3,
		},
		{
			name:     "duplicata: mesma sequence ja aplicada",
			snapshot: snap(StatusCreated, 1),
			event:    evt(EventCreated, 1),
			wantOut:  OutcomeStale,
		},
		{
			name:     "reordenacao: evento atrasado com sequence menor",
			snapshot: snap(StatusAuthorized, 2),
			event:    evt(EventCreated, 1),
			wantOut:  OutcomeStale,
		},
		{
			name:     "transicao ilegal: pula autorizacao indo direto para liquidada",
			snapshot: snap(StatusCreated, 1),
			event:    evt(EventSettled, 2),
			wantOut:  OutcomeIllegal,
		},
		{
			name:     "transicao ilegal: evento em transacao ja finalizada",
			snapshot: snap(StatusSettled, 3),
			event:    evt(EventRejected, 4),
			wantOut:  OutcomeIllegal,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Decide(tt.snapshot, tt.event)
			if got.Outcome != tt.wantOut {
				t.Fatalf("Outcome = %v, want %v (reason: %s)", got.Outcome, tt.wantOut, got.Reason)
			}
			if tt.wantOut == OutcomeApply {
				if got.Snapshot.Status != tt.wantStatus {
					t.Errorf("Snapshot.Status = %v, want %v", got.Snapshot.Status, tt.wantStatus)
				}
				if got.Snapshot.LastSequence != tt.wantSeq {
					t.Errorf("Snapshot.LastSequence = %v, want %v", got.Snapshot.LastSequence, tt.wantSeq)
				}
			}
		})
	}
}

// TestDecide_ReplayConvergesToSameFinalState simula uma redelivery do Kafka:
// o mesmo lote de eventos e "reproduzido" duas vezes sobre a maquina de
// estados pura. Sem nenhuma camada de dedup, o guard de sequence por si so
// ja deve bloquear o replay como "stale", entao o estado final e identico.
func TestDecide_ReplayConvergesToSameFinalState(t *testing.T) {
	events := []Event{
		evt(EventCreated, 1),
		evt(EventAuthorized, 2),
		evt(EventSettled, 3),
	}

	fold := func(events []Event) Snapshot {
		s := Snapshot{TransactionID: "tx-1"}
		for _, e := range events {
			d := Decide(s, e)
			if d.Outcome == OutcomeApply {
				s = d.Snapshot
			}
			// stale/illegal: snapshot nao muda, exatamente o comportamento
			// que queremos validar no replay.
		}
		return s
	}

	first := fold(events)
	// replay: concatena o mesmo lote de novo, como um consumer group faria
	// apos um rebalance que reentrega offsets nao commitados.
	second := fold(append(append([]Event{}, events...), events...))

	if first != second {
		t.Fatalf("replay nao convergiu: first=%+v second=%+v", first, second)
	}
	if second.Status != StatusSettled || second.LastSequence != 3 {
		t.Fatalf("estado final inesperado: %+v", second)
	}
}
