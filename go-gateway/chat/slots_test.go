package chat

import (
	"fmt"
	"sync"
	"testing"
)

func TestSlotsCombinedCapsAndIdempotentRelease(t *testing.T) {
	var slots Slots
	member := AdmissionMember{ID: "a", ConcurrencyLimit: 1}
	old := slots.TryAcquire(member)
	if old == nil || slots.TryAcquire(member) != nil {
		t.Fatal("expected member cap independent of global occupancy")
	}
	old()
	current := slots.TryAcquire(member)
	if current == nil {
		t.Fatal("released slot not available")
	}
	defer current()
	old()
	if slots.TryAcquire(member) != nil {
		t.Fatal("old double release freed a different request's slot")
	}
	for i := 1; i < globalConcurrencyLimit; i++ {
		release := slots.TryAcquire(AdmissionMember{ID: fmt.Sprintf("member-%d", i), ConcurrencyLimit: 1})
		if release == nil {
			t.Fatalf("eligible member %d rejected below gateway cap", i)
		}
		defer release()
	}
	if slots.TryAcquire(AdmissionMember{ID: "over", ConcurrencyLimit: 1}) != nil {
		t.Fatal("gateway cap ignored for a newly admitted member")
	}
}

func TestSlotsConcurrentAcquisition(t *testing.T) {
	var slots Slots
	start := make(chan struct{})
	releases := make(chan func(), 40)
	var wg sync.WaitGroup
	for i := 0; i < cap(releases); i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			releases <- slots.TryAcquire(AdmissionMember{ID: fmt.Sprintf("fixture-%d", i), ConcurrencyLimit: 1})
		}(i)
	}
	close(start)
	wg.Wait()
	close(releases)
	var ready []func()
	for lease := range releases {
		if lease != nil {
			ready = append(ready, lease)
		}
	}
	if len(ready) != globalConcurrencyLimit {
		t.Fatalf("concurrent batch admitted %d, want %d", len(ready), globalConcurrencyLimit)
	}
	for _, lease := range ready {
		lease()
	}
	if len(slots.members) != 0 || slots.active != 0 {
		t.Fatal("released counters retained state")
	}
}
