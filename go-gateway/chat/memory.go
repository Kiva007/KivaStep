package chat

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"sync"
)

// MemoryLedger accepts one synthetic test identity. It is intentionally not
// a model of production SQLite concurrency, period or reconciliation rules.
type MemoryLedger struct {
	mu       sync.Mutex
	digest   [32]byte
	budget   int64
	used     int64
	next     uint64
	requests map[string]*DemoRow
}

type DemoRow struct {
	ID        string  `json:"id"`
	Hold      int64   `json:"hold"`
	Result    *Result `json:"result"`
	Finalizes int     `json:"finalizes"`
}

func NewMemoryLedger(token string, budget int64) *MemoryLedger {
	return &MemoryLedger{digest: sha256.Sum256([]byte(token)), budget: budget, requests: map[string]*DemoRow{}}
}

func (m *MemoryLedger) Authenticate(ctx context.Context, value string) (AdmissionMember, error) {
	if err := ctx.Err(); err != nil {
		return AdmissionMember{}, err
	}
	token := sha256.Sum256([]byte(value))
	if subtle.ConstantTimeCompare(token[:], m.digest[:]) != 1 {
		return AdmissionMember{}, Reject{401, "invalid_member_key"}
	}
	return AdmissionMember{ID: "demo-member", ConcurrencyLimit: globalConcurrencyLimit}, nil
}

func (m *MemoryLedger) Reserve(ctx context.Context, r AdmissionRequest) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	member, err := m.Authenticate(ctx, r.MemberToken)
	if err != nil {
		return "", err
	}
	if member.ID != r.MemberID {
		return "", Reject{401, "invalid_member_key"}
	}
	if r.Hold > m.budget-m.used {
		return "", Reject{429, "member_budget_exhausted"}
	}
	id := fmt.Sprintf("demo-%d", m.next+1)
	m.next++
	m.used += r.Hold
	m.requests[id] = &DemoRow{ID: id, Hold: r.Hold}
	return id, nil
}

func (m *MemoryLedger) Finalize(ctx context.Context, id string, result Result) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r, ok := m.requests[id]
	if !ok {
		return fmt.Errorf("unknown fixture request")
	}
	if r.Finalizes != 0 {
		return fmt.Errorf("duplicate fixture finalization")
	}
	r.Result, r.Finalizes = &result, 1
	switch result.Status {
	case "settled":
		m.used = m.used - r.Hold + *result.Consumed
	case "released":
		m.used -= r.Hold
	}
	return nil
}

func (m *MemoryLedger) Row(id string) (DemoRow, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.requests[id]
	if !ok {
		return DemoRow{}, false
	}
	return *r, true
}
