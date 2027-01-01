package pd

import (
	"sync"
	"time"
)

// Lease tracks an in-flight KV handoff artifact so orphaned files can be reclaimed on timeout or failure.
type Lease struct {
	ReqID     string
	Artifact  string
	DstWorker string
	ExpiresAt time.Time
}

// LeaseManager tracks active KV handoff leases and reclaims expired entries.
type LeaseManager struct {
	mu      sync.Mutex
	leases  map[string]Lease
	onClean func(artifact string)
}

// NewLeaseManager constructs a LeaseManager with an optional cleanup callback invoked on release or expiry.
func NewLeaseManager(onClean func(artifact string)) *LeaseManager {
	return &LeaseManager{
		leases:  make(map[string]Lease),
		onClean: onClean,
	}
}

// Acquire registers a lease for reqID until now + ttl.
func (m *LeaseManager) Acquire(reqID, artifact, dstWorker string, ttl time.Duration) Lease {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	lease := Lease{
		ReqID:     reqID,
		Artifact:  artifact,
		DstWorker: dstWorker,
		ExpiresAt: time.Now().Add(ttl),
	}
	m.mu.Lock()
	m.leases[reqID] = lease
	m.mu.Unlock()
	return lease
}

// Release removes the lease for reqID and invokes the cleanup callback if registered.
func (m *LeaseManager) Release(reqID string) (Lease, bool) {
	m.mu.Lock()
	lease, ok := m.leases[reqID]
	if ok {
		delete(m.leases, reqID)
	}
	m.mu.Unlock()

	if ok && m.onClean != nil && lease.Artifact != "" {
		m.onClean(lease.Artifact)
	}
	return lease, ok
}

// SweepExpired removes all leases expired at or before now and returns them.
func (m *LeaseManager) SweepExpired(now time.Time) []Lease {
	m.mu.Lock()
	var expired []Lease
	for id, lease := range m.leases {
		if !now.Before(lease.ExpiresAt) {
			expired = append(expired, lease)
			delete(m.leases, id)
		}
	}
	m.mu.Unlock()

	if m.onClean != nil {
		for _, lease := range expired {
			if lease.Artifact != "" {
				m.onClean(lease.Artifact)
			}
		}
	}
	return expired
}

// ActiveCount returns the number of currently tracked leases.
func (m *LeaseManager) ActiveCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.leases)
}
