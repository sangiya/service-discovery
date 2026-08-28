package registry_test

import (
	"errors"
	"testing"
	"time"

	"github.com/sangiya/service-discovery/internal/registry"
)

func inst(id, svc, addr string, port int) registry.Instance {
	return registry.Instance{ID: id, Service: svc, Address: addr, Port: port}
}

func TestRegisterAndLookup(t *testing.T) {
	r := registry.New(5 * time.Second)
	defer r.Stop()
	r.Register(inst("i1", "order-service", "10.0.0.1", 8080))
	r.Register(inst("i2", "order-service", "10.0.0.2", 8080))

	instances, err := r.Lookup("order-service")
	if err != nil || len(instances) != 2 {
		t.Fatalf("expected 2 instances; got %d err=%v", len(instances), err)
	}
}

func TestLookup_ReturnsNotFoundForUnknownService(t *testing.T) {
	r := registry.New(5 * time.Second)
	defer r.Stop()
	_, err := r.Lookup("unknown")
	if !errors.Is(err, registry.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestDeregister(t *testing.T) {
	r := registry.New(5 * time.Second)
	defer r.Stop()
	r.Register(inst("i1", "svc", "addr", 8080))
	r.Deregister("i1")
	_, err := r.Lookup("svc")
	if !errors.Is(err, registry.ErrNotFound) {
		t.Fatal("expected ErrNotFound after deregister")
	}
}

func TestHeartbeat_KeepsInstanceAlive(t *testing.T) {
	r := registry.New(100 * time.Millisecond)
	defer r.Stop()
	r.Register(inst("i1", "svc", "addr", 8080))

	// Heartbeat before TTL expires
	for i := 0; i < 5; i++ {
		time.Sleep(30 * time.Millisecond)
		if err := r.Heartbeat("i1"); err != nil {
			t.Fatalf("heartbeat failed: %v", err)
		}
	}
	if _, err := r.Lookup("svc"); err != nil {
		t.Fatal("instance should still be alive after heartbeats")
	}
}

func TestExpiry_RemovesStaleInstance(t *testing.T) {
	r := registry.New(50 * time.Millisecond)
	defer r.Stop()
	r.Register(inst("i1", "svc", "addr", 8080))
	time.Sleep(200 * time.Millisecond) // let reaper run

	_, err := r.Lookup("svc")
	if !errors.Is(err, registry.ErrNotFound) {
		t.Fatal("expected stale instance to be reaped")
	}
}

func TestRandom_ReturnsAnInstance(t *testing.T) {
	r := registry.New(5 * time.Second)
	defer r.Stop()
	r.Register(inst("i1", "svc", "10.0.0.1", 8080))
	r.Register(inst("i2", "svc", "10.0.0.2", 8080))

	chosen, err := r.Random("svc")
	if err != nil || chosen == nil {
		t.Fatalf("Random failed: %v", err)
	}
}
