package nats

import (
	"context"
	"net/url"
	"time"
)

// A server that joins a cluster sets up several routes to every other server
// within a few milliseconds. A request sent in between can be lost: a message
// takes one route only, so a server that knows about the request but is not the
// one to answer it keeps it, and the sender waits until its timeout. For a
// stateless server every JetStream request is such a request, so it waits until
// the routes have settled before it sends the first one.
const (
	routesQuiet     = 250 * time.Millisecond // no new route for this long: settled
	routesSettleMax = 2 * time.Second        // a configured server may be down
	routesPoll      = 10 * time.Millisecond
)

// SettleRoutes waits until the embedded server is connected to as many servers
// as its routes name and the number of routes stopped changing. It
// gives up after routesSettleMax and returns false, since a server may be down.
// In client-only mode and without routes there is nothing to wait for.
func (m *natsManager) SettleRoutes(ctx context.Context) bool {
	m.mu.RLock()
	ns, want := m.server, m.routeCount
	m.mu.RUnlock()
	if ns == nil || want == 0 {
		return true
	}
	return waitSettled(ctx, want, ns.NumRemotes, ns.NumRoutes)
}

// waitSettled polls until remotes reaches want and routes has not changed for
// routesQuiet, at most routesSettleMax or until ctx ends. It reports whether
// they settled.
func waitSettled(ctx context.Context, want int, remotes, routes func() int) bool {
	ctx, cancel := context.WithTimeout(ctx, routesSettleMax)
	defer cancel()
	tick := time.NewTicker(routesPoll)
	defer tick.Stop()

	last, since := routes(), time.Now()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-tick.C:
		}
		if n := routes(); n != last {
			last, since = n, time.Now()
		}
		if remotes() >= want && time.Since(since) >= routesQuiet {
			return true
		}
	}
}

// distinctHosts counts the different host:port pairs of routes.
func distinctHosts(routes []*url.URL) int {
	hosts := make(map[string]bool, len(routes))
	for _, u := range routes {
		hosts[u.Host] = true
	}
	return len(hosts)
}
