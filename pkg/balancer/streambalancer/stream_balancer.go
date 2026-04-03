// Package streambalancer provides a gRPC load balancer that transparently opens
// additional connections to the same backend when existing connections approach
// their MaxConcurrentStreams limit.
//
// # Usage
//
//	func init() {
//	    streambalancer.Register(streambalancer.Config{
//	        SaturationThreshold: 100, // match the server's MaxConcurrentStreams
//	    })
//	}
//
//	conn, err := grpc.NewClient("myserver:443",
//	    grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"streambalancer":{}}]}`),
//	)
package streambalancer

import (
	"sync"
	"time"

	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/connectivity"
	expstats "google.golang.org/grpc/experimental/stats"
	"google.golang.org/grpc/resolver"
)

// Name is the registered name of this balancer policy.
const Name = "streambalancer"

// Metric names for metrics emitted by this balancer.
// Pass these to the gRPC OpenTelemetry stats handler's MetricsOptions.Metrics
// to enable them (they are off by default).
const (
	MetricSaturationSignals  = "grpc.lb.streambalancer.saturation_signals"
	MetricConnectionsCreated = "grpc.lb.streambalancer.connections_created"
	MetricConnectionsRemoved = "grpc.lb.streambalancer.connections_removed"
	MetricExpansionCapped    = "grpc.lb.streambalancer.expansion_capped"
	MetricPickNoReady        = "grpc.lb.streambalancer.pick_no_ready"
	MetricOpenConnections    = "grpc.lb.streambalancer.open_connections"
	MetricInflightRPCs       = "grpc.lb.streambalancer.inflight_rpcs"
)

// Metrics is the set of all metric names emitted by this balancer.
var Metrics = []string{
	MetricSaturationSignals,
	MetricConnectionsCreated,
	MetricConnectionsRemoved,
	MetricExpansionCapped,
	MetricPickNoReady,
	MetricOpenConnections,
	MetricInflightRPCs,
}

var (
	saturationSignals = expstats.RegisterInt64Count(expstats.MetricDescriptor{
		Name:        MetricSaturationSignals,
		Description: "EXPERIMENTAL. Number of times a connection reached the saturation threshold, triggering pool expansion.",
		Unit:        "{signal}",
		Labels:      []string{"grpc.target"},
		Default:     false,
	})
	connectionsCreated = expstats.RegisterInt64Count(expstats.MetricDescriptor{
		Name:        MetricConnectionsCreated,
		Description: "EXPERIMENTAL. Number of new connections opened due to saturation.",
		Unit:        "{connection}",
		Labels:      []string{"grpc.target"},
		Default:     false,
	})
	connectionsRemoved = expstats.RegisterInt64Count(expstats.MetricDescriptor{
		Name:        MetricConnectionsRemoved,
		Description: "EXPERIMENTAL. Number of surplus connections removed (idle timeout or transient failure).",
		Unit:        "{connection}",
		Labels:      []string{"grpc.target"},
		Default:     false,
	})
	expansionCapped = expstats.RegisterInt64Count(expstats.MetricDescriptor{
		Name:        MetricExpansionCapped,
		Description: "EXPERIMENTAL. Number of times pool expansion was skipped because MaxConnsPerAddress was reached.",
		Unit:        "{event}",
		Labels:      []string{"grpc.target"},
		Default:     false,
	})
	pickNoReady = expstats.RegisterInt64Count(expstats.MetricDescriptor{
		Name:        MetricPickNoReady,
		Description: "EXPERIMENTAL. Number of pick attempts that found no ready connections.",
		Unit:        "{pick}",
		Labels:      []string{"grpc.target"},
		Default:     false,
	})
	openConnectionsGauge = expstats.RegisterInt64AsyncGauge(expstats.MetricDescriptor{
		Name:        MetricOpenConnections,
		Description: "EXPERIMENTAL. Current number of open connections managed by the balancer.",
		Unit:        "{connection}",
		Labels:      []string{"grpc.target"},
		Default:     false,
	})
	inflightRPCsGauge = expstats.RegisterInt64AsyncGauge(expstats.MetricDescriptor{
		Name:        MetricInflightRPCs,
		Description: "EXPERIMENTAL. Current number of in-flight RPCs across all connections.",
		Unit:        "{rpc}",
		Labels:      []string{"grpc.target"},
		Default:     false,
	})
)

const (
	defaultSaturationThreshold = int32(100)
	defaultMaxConnsPerAddress  = 10
	defaultIdleTimeout         = 30 * time.Second
)

// Config controls the streambalancer behaviour.
type Config struct {
	// SaturationThreshold is the number of in-flight RPCs on a single
	// connection that triggers opening a new connection to the same address.
	// Set this to the server's MaxConcurrentStreams value (or slightly below).
	// Default: 100.
	SaturationThreshold int32

	// MaxConnsPerAddress is the maximum number of simultaneous connections
	// opened to a single backend address.  Default: 10.
	MaxConnsPerAddress int

	// IdleTimeout is how long a surplus connection (when more than one exists
	// per address) must have zero in-flight RPCs before it is shut down.
	// Default: 30s.
	IdleTimeout time.Duration
}

func (c Config) withDefaults() Config {
	if c.SaturationThreshold <= 0 {
		c.SaturationThreshold = defaultSaturationThreshold
	}
	if c.MaxConnsPerAddress <= 0 {
		c.MaxConnsPerAddress = defaultMaxConnsPerAddress
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = defaultIdleTimeout
	}
	return c
}

// Register registers the multiconn balancer with the given configuration.
// It must be called exactly once, before any gRPC connections are created
// (e.g. from an init() function or from the top of main).
func Register(cfg Config) {
	balancer.Register(&builder{cfg: cfg.withDefaults()})
}

type builder struct{ cfg Config }

func (b *builder) Name() string { return Name }

func (b *builder) Build(cc balancer.ClientConn, opts balancer.BuildOptions) balancer.Balancer {
	bal := &mcBalancer{
		cc:              cc,
		cfg:             b.cfg,
		addrToConns:     make(map[resolver.Address][]*connEntry),
		scToEntry:       make(map[balancer.SubConn]*connEntry),
		expandCh:        make(chan resolver.Address, 32),
		done:            make(chan struct{}),
		metricsRecorder: cc.MetricsRecorder(),
		target:          opts.Target.String(),
	}
	bal.asyncCleanup = bal.metricsRecorder.RegisterAsyncReporter(
		expstats.AsyncMetricReporterFunc(func(rec expstats.AsyncMetricsRecorder) error {
			bal.mu.Lock()
			var conns, inflight int64
			for _, entries := range bal.addrToConns {
				conns += int64(len(entries))
				for _, e := range entries {
					e.mu.Lock()
					inflight += int64(e.numInFlight)
					e.mu.Unlock()
				}
			}
			bal.mu.Unlock()
			openConnectionsGauge.Record(rec, conns, bal.target)
			inflightRPCsGauge.Record(rec, inflight, bal.target)
			return nil
		}),
		openConnectionsGauge,
		inflightRPCsGauge,
	)
	go bal.background()
	return bal
}

// connEntry holds one SubConn and its runtime state.
//
// All fields are protected by mu except sc and addr which are written once
// (before the entry is shared) and read-only thereafter.
type connEntry struct {
	sc   balancer.SubConn
	addr resolver.Address

	mu          sync.Mutex
	state       connectivity.State
	numInFlight int32
	// lastIdle is the time numInFlight last dropped to zero.
	// Zero value means the connection has not yet been used or is currently
	// active.
	lastIdle time.Time
}

type mcBalancer struct {
	cc              balancer.ClientConn
	cfg             Config
	metricsRecorder expstats.MetricsRecorder
	target          string
	asyncCleanup    func()

	mu          sync.Mutex
	addrToConns map[resolver.Address][]*connEntry
	scToEntry   map[balancer.SubConn]*connEntry

	expandCh chan resolver.Address // signals the background goroutine to expand
	done     chan struct{}
}

// background handles connection expansion and idle-connection cleanup.
func (b *mcBalancer) background() {
	ticker := time.NewTicker(b.cfg.IdleTimeout / 2)
	defer ticker.Stop()
	for {
		select {
		case <-b.done:
			return
		case addr := <-b.expandCh:
			b.doExpand(addr)
		case <-ticker.C:
			b.removeIdle()
		}
	}
}

func (b *mcBalancer) doExpand(addr resolver.Address) {
	b.mu.Lock()
	n := len(b.addrToConns[addr])
	b.mu.Unlock()
	if n >= b.cfg.MaxConnsPerAddress {
		expansionCapped.Record(b.metricsRecorder, 1, b.target)
		return
	}
	b.createConn(addr)
}

// createConn creates, registers, and connects a new SubConn to addr.
func (b *mcBalancer) createConn(addr resolver.Address) {
	// Check cap before doing any work.
	b.mu.Lock()
	if len(b.addrToConns[addr]) >= b.cfg.MaxConnsPerAddress {
		b.mu.Unlock()
		return
	}
	b.mu.Unlock()

	entry := &connEntry{addr: addr, state: connectivity.Idle}

	// sc is captured by the closure below.  It is assigned before Connect()
	// is called, and the StateListener won't fire until after Connect(), so
	// the closure always observes the final sc value.
	var sc balancer.SubConn
	var err error
	sc, err = b.cc.NewSubConn([]resolver.Address{addr}, balancer.NewSubConnOptions{
		StateListener: func(scs balancer.SubConnState) {
			b.onSubConnState(sc, entry, scs)
		},
	})
	if err != nil {
		return
	}
	entry.sc = sc

	b.mu.Lock()
	// Re-check cap in case another goroutine raced us.
	if len(b.addrToConns[addr]) >= b.cfg.MaxConnsPerAddress {
		b.mu.Unlock()
		sc.Shutdown()
		return
	}
	b.addrToConns[addr] = append(b.addrToConns[addr], entry)
	b.scToEntry[sc] = entry
	b.mu.Unlock()

	connectionsCreated.Record(b.metricsRecorder, 1, b.target)
	sc.Connect()
}

func (b *mcBalancer) onSubConnState(sc balancer.SubConn, entry *connEntry, scs balancer.SubConnState) {
	entry.mu.Lock()
	entry.state = scs.ConnectivityState
	// Mark new idle time when we first become READY with no in-flight RPCs,
	// so that a surplus connection that is never used can still be cleaned up.
	if scs.ConnectivityState == connectivity.Ready && entry.numInFlight == 0 && entry.lastIdle.IsZero() {
		entry.lastIdle = time.Now()
	}
	entry.mu.Unlock()

	switch scs.ConnectivityState {
	case connectivity.Shutdown:
		b.mu.Lock()
		b.removeEntry(sc, entry)
		b.mu.Unlock()

	case connectivity.TransientFailure:
		// Remove surplus failed connections immediately so they don't
		// degrade picks.
		b.mu.Lock()
		if len(b.addrToConns[entry.addr]) > 1 {
			b.removeEntry(sc, entry)
			b.mu.Unlock()
			connectionsRemoved.Record(b.metricsRecorder, 1, b.target)
			sc.Shutdown()
		} else {
			b.mu.Unlock()
		}
	}

	b.updatePicker()
}

// removeEntry removes sc/entry from the internal maps.  Caller must hold b.mu.
func (b *mcBalancer) removeEntry(sc balancer.SubConn, entry *connEntry) {
	delete(b.scToEntry, sc)
	entries := b.addrToConns[entry.addr]
	for i, e := range entries {
		if e == entry {
			b.addrToConns[entry.addr] = append(entries[:i], entries[i+1:]...)
			break
		}
	}
}

// TODO: removing idle connections likely won't do anything so long as the
// number of in-flight RPCs is greater than the number of connections, since the
// picker will always pick the least loaded. We should have better
// compacting/usage detection so we don't end up with a bunch of 5% utilized
// connections when we could have fewer connections that are like 70% utilized.

// removeIdle shuts down surplus connections that have been idle longer than
// IdleTimeout.
func (b *mcBalancer) removeIdle() {
	now := time.Now()
	b.mu.Lock()
	var toShutdown []*connEntry
	for addr, entries := range b.addrToConns {
		if len(entries) <= 1 {
			continue
		}
		var keep []*connEntry
		for _, e := range entries {
			e.mu.Lock()
			isIdle := e.numInFlight == 0 && !e.lastIdle.IsZero() && now.Sub(e.lastIdle) > b.cfg.IdleTimeout
			e.mu.Unlock()
			if isIdle {
				toShutdown = append(toShutdown, e)
				delete(b.scToEntry, e.sc)
			} else {
				keep = append(keep, e)
			}
		}
		// Always keep at least one connection per address.
		if len(keep) == 0 && len(toShutdown) > 0 {
			rescued := toShutdown[len(toShutdown)-1]
			toShutdown = toShutdown[:len(toShutdown)-1]
			keep = []*connEntry{rescued}
			b.scToEntry[rescued.sc] = rescued
		}
		b.addrToConns[addr] = keep
	}
	b.mu.Unlock()

	for _, e := range toShutdown {
		e.sc.Shutdown()
	}
	if len(toShutdown) > 0 {
		connectionsRemoved.Record(b.metricsRecorder, int64(len(toShutdown)), b.target)
		b.updatePicker()
	}
}

// UpdateClientConnState is called by gRPC when the resolver produces a new
// address list.
func (b *mcBalancer) UpdateClientConnState(state balancer.ClientConnState) error {
	incoming := make(map[resolver.Address]bool)
	for _, ep := range state.ResolverState.Endpoints {
		for _, a := range ep.Addresses {
			incoming[a] = true
		}
	}
	// Handle resolvers that still populate the deprecated Addresses field.
	for _, a := range state.ResolverState.Addresses {
		incoming[a] = true
	}

	b.mu.Lock()
	// Shut down connections for addresses that are no longer present.
	for addr, entries := range b.addrToConns {
		if !incoming[addr] {
			for _, e := range entries {
				delete(b.scToEntry, e.sc)
				e.sc.Shutdown()
			}
			delete(b.addrToConns, addr)
		}
	}
	// Identify newly added addresses.
	var fresh []resolver.Address
	for addr := range incoming {
		if _, exists := b.addrToConns[addr]; !exists {
			fresh = append(fresh, addr)
		}
	}
	b.mu.Unlock()

	for _, addr := range fresh {
		b.createConn(addr)
	}
	return nil
}

func (b *mcBalancer) ResolverError(_ error) {
	b.updatePicker()
}

// UpdateSubConnState is the deprecated callback; state changes arrive via the
// StateListener set in NewSubConnOptions instead.
func (b *mcBalancer) UpdateSubConnState(_ balancer.SubConn, _ balancer.SubConnState) {}

// ExitIdle reconnects any SubConns that are in the IDLE state.
func (b *mcBalancer) ExitIdle() {
	b.mu.Lock()
	var idle []balancer.SubConn
	for _, entries := range b.addrToConns {
		for _, e := range entries {
			e.mu.Lock()
			if e.state == connectivity.Idle {
				idle = append(idle, e.sc)
			}
			e.mu.Unlock()
		}
	}
	b.mu.Unlock()
	for _, sc := range idle {
		sc.Connect()
	}
}

func (b *mcBalancer) Close() {
	close(b.done)
	if b.asyncCleanup != nil {
		b.asyncCleanup()
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	for sc := range b.scToEntry {
		sc.Shutdown()
	}
}

// updatePicker builds a fresh picker from the current READY connections and
// pushes it to the ClientConn.
func (b *mcBalancer) updatePicker() {
	b.mu.Lock()
	var ready []*connEntry
	overall := connectivity.TransientFailure
	for _, entries := range b.addrToConns {
		for _, e := range entries {
			e.mu.Lock()
			st := e.state
			e.mu.Unlock()
			switch st {
			case connectivity.Ready:
				ready = append(ready, e)
				overall = connectivity.Ready
			case connectivity.Connecting, connectivity.Idle:
				if overall != connectivity.Ready {
					overall = connectivity.Connecting
				}
			}
		}
	}
	expandCh := b.expandCh
	cfg := b.cfg
	b.mu.Unlock()

	mr := b.metricsRecorder
	tgt := b.target
	if len(ready) == 0 {
		b.cc.UpdateState(balancer.State{
			ConnectivityState: overall,
			Picker:            &errPicker{err: balancer.ErrNoSubConnAvailable, metricsRecorder: mr, target: tgt},
		})
		return
	}
	b.cc.UpdateState(balancer.State{
		ConnectivityState: connectivity.Ready,
		Picker:            &leastConnPicker{conns: ready, cfg: cfg, expandCh: expandCh, metricsRecorder: mr, target: tgt},
	})
}

// errPicker always returns an error (used when no SubConns are ready).
type errPicker struct {
	err             error
	metricsRecorder expstats.MetricsRecorder
	target          string
}

func (p *errPicker) Pick(_ balancer.PickInfo) (balancer.PickResult, error) {
	pickNoReady.Record(p.metricsRecorder, 1, p.target)
	return balancer.PickResult{}, p.err
}

// leastConnPicker selects the READY SubConn with the fewest in-flight RPCs.
// If the winner is at or above SaturationThreshold, it signals the background
// goroutine to open a new connection.
type leastConnPicker struct {
	conns           []*connEntry
	cfg             Config
	expandCh        chan<- resolver.Address
	metricsRecorder expstats.MetricsRecorder
	target          string
}

func (p *leastConnPicker) Pick(_ balancer.PickInfo) (balancer.PickResult, error) {
	if len(p.conns) == 0 {
		return balancer.PickResult{}, balancer.ErrNoSubConnAvailable
	}

	// Linear scan: find the entry with the lowest numInFlight.
	best := p.conns[0]
	best.mu.Lock()
	bestLoad := best.numInFlight
	best.mu.Unlock()

	for _, c := range p.conns[1:] {
		c.mu.Lock()
		load := c.numInFlight
		c.mu.Unlock()
		if load < bestLoad {
			best = c
			bestLoad = load
		}
	}

	// Signal expansion if approaching saturation (fires one slot before the
	// threshold so the background goroutine can start dialing early).
	if bestLoad >= p.cfg.SaturationThreshold-1 {
		saturationSignals.Record(p.metricsRecorder, 1, p.target)
		select {
		case p.expandCh <- best.addr:
		default:
		}
	}

	// If the best connection is already at or above the threshold, don't queue
	// on it — let gRPC hold the RPC and retry once a new connection is ready.
	if bestLoad >= p.cfg.SaturationThreshold {
		return balancer.PickResult{}, balancer.ErrNoSubConnAvailable
	}

	// Reserve the slot.
	best.mu.Lock()
	best.numInFlight++
	best.lastIdle = time.Time{} // clear idle timestamp while active
	best.mu.Unlock()

	entry := best
	return balancer.PickResult{
		SubConn: best.sc,
		Done: func(_ balancer.DoneInfo) {
			entry.mu.Lock()
			entry.numInFlight--
			if entry.numInFlight == 0 {
				entry.lastIdle = time.Now()
			}
			entry.mu.Unlock()
		},
	}, nil
}
