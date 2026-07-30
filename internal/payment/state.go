package payment

type EventType string

const (
	EventCreated    EventType = "CRIADA"
	EventAuthorized EventType = "AUTORIZADA"
	EventSettled    EventType = "LIQUIDADA"
	EventRejected   EventType = "REJEITADA"
)

type Status string

const (
	StatusNone       Status = ""
	StatusCreated    Status = "CRIADA"
	StatusAuthorized Status = "AUTORIZADA"
	StatusSettled    Status = "LIQUIDADA"
	StatusRejected   Status = "REJEITADA"
)

type Event struct {
	EventID       string
	TransactionID string
	Type          EventType
	Sequence      int64
}

type Snapshot struct {
	TransactionID string
	Status        Status
	LastSequence  int64
}

type Outcome int

const (
	OutcomeApply Outcome = iota

	OutcomeStale

	OutcomeIllegal
)

type Decision struct {
	Outcome Outcome

	Snapshot Snapshot
	Reason string
}


var transitions = map[Status]map[EventType]Status{
	StatusNone:       {EventCreated: StatusCreated},
	StatusCreated:    {EventAuthorized: StatusAuthorized, EventRejected: StatusRejected},
	StatusAuthorized: {EventSettled: StatusSettled, EventRejected: StatusRejected},
}

func Decide(snapshot Snapshot, event Event) Decision {

	if event.Sequence <= snapshot.LastSequence {
		return Decision{
			Outcome:  OutcomeStale,
			Snapshot: snapshot,
			Reason:   "sequence <= ultimo aplicado: evento duplicado ou atrasado",
		}
	}

	next, ok := transitions[snapshot.Status][event.Type]
	if !ok {
		return Decision{
			Outcome:  OutcomeIllegal,
			Snapshot: snapshot,
			Reason:   "transicao nao permitida: " + string(snapshot.Status) + " -> " + string(event.Type),
		}
	}

	return Decision{
		Outcome: OutcomeApply,
		Snapshot: Snapshot{
			TransactionID: event.TransactionID,
			Status:        next,
			LastSequence:  event.Sequence,
		},
	}
}
