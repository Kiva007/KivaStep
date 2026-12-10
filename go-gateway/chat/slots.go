package chat

import "sync"

const globalConcurrencyLimit = 8

// Slots is a process-local limiter for one gateway. Share the same instance
// across all routes using the global gate. The zero value is ready to use;
// do not copy a limiter after it has been used.
type Slots struct {
	mu      sync.Mutex
	active  int
	members map[string]int
}

// TryAcquire checks the gateway and member limits together. Nil means the
// attempt made no state change. A successful lease releases at most once;
// a stale release cannot free another request's lease.
func (s *Slots) TryAcquire(member AdmissionMember) func() {
	s.mu.Lock()
	if member.ID == "" || member.ConcurrencyLimit <= 0 ||
		s.active >= globalConcurrencyLimit || s.members[member.ID] >= member.ConcurrencyLimit {
		s.mu.Unlock()
		return nil
	}
	if s.members == nil {
		s.members = make(map[string]int)
	}
	s.active++
	s.members[member.ID]++
	s.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.active--
			if s.members[member.ID] == 1 {
				delete(s.members, member.ID)
			} else {
				s.members[member.ID]--
			}
		})
	}
}
