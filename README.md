# service-discovery

In-memory service registry in Go with TTL-based heartbeat expiry and random load balancing. Covers the core service-discovery lifecycle: register → heartbeat → lookup → deregister, with a background reaper that removes stale instances.

## Usage

```go
r := registry.New(30 * time.Second) // 30 s TTL
r.Register(registry.Instance{ID: "i1", Service: "order-service", Address: "10.0.0.1", Port: 8080})

go func() {
    for range time.Tick(10 * time.Second) { r.Heartbeat("i1") }
}()

inst, _ := r.Random("order-service") // random load balancing
```

## Tech Stack

- Go 1.24 · standard library only
