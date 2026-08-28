// Package registry implements an in-memory service registry with TTL-based expiry.
// Services register, heartbeat to renew, and deregister on shutdown.
// A background reaper removes stale entries that miss their heartbeat window.
package registry

import (
	"errors"
	"math/rand"
	"sync"
	"time"
)

// ErrNotFound is returned when no healthy instances are registered for a service.
var ErrNotFound = errors.New("no healthy instances found")

// Instance represents a registered service endpoint.
type Instance struct {
	ID        string
	Service   string
	Address   string
	Port      int
	Tags      []string
	RegisteredAt time.Time
	LastHeartbeat time.Time
}

// Registry stores service instances and expires stale ones.
type Registry struct {
	mu        sync.RWMutex
	instances map[string]*Instance // key: instance ID
	ttl       time.Duration
	stop      chan struct{}
}

// New creates a Registry with the given TTL for heartbeat expiry.
func New(ttl time.Duration) *Registry {
	r := &Registry{
		instances: make(map[string]*Instance),
		ttl:       ttl,
		stop:      make(chan struct{}),
	}
	go r.reap()
	return r
}

// Register adds or updates an instance.
func (r *Registry) Register(inst Instance) {
	r.mu.Lock()
	defer r.mu.Unlock()
	inst.RegisteredAt = time.Now()
	inst.LastHeartbeat = time.Now()
	r.instances[inst.ID] = &inst
}

// Heartbeat refreshes the TTL for an instance.
func (r *Registry) Heartbeat(instanceID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	inst, ok := r.instances[instanceID]
	if !ok {
		return errors.New("instance not found: " + instanceID)
	}
	inst.LastHeartbeat = time.Now()
	return nil
}

// Deregister removes an instance immediately.
func (r *Registry) Deregister(instanceID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.instances, instanceID)
}

// Lookup returns all healthy instances for the given service name.
func (r *Registry) Lookup(service string) ([]Instance, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []Instance
	for _, inst := range r.instances {
		if inst.Service == service {
			out = append(out, *inst)
		}
	}
	if len(out) == 0 {
		return nil, ErrNotFound
	}
	return out, nil
}

// Random picks one healthy instance for the given service using random load balancing.
func (r *Registry) Random(service string) (*Instance, error) {
	instances, err := r.Lookup(service)
	if err != nil {
		return nil, err
	}
	chosen := instances[rand.Intn(len(instances))]
	return &chosen, nil
}

// Stop shuts down the background reaper.
func (r *Registry) Stop() { close(r.stop) }

func (r *Registry) reap() {
	ticker := time.NewTicker(r.ttl / 2)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			r.mu.Lock()
			for id, inst := range r.instances {
				if time.Since(inst.LastHeartbeat) > r.ttl {
					delete(r.instances, id)
				}
			}
			r.mu.Unlock()
		case <-r.stop:
			return
		}
	}
}
