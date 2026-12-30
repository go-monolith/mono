package nats

import (
	"context"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"time"
)

// RouteNamesPoll and RouteNamesMax are how often and how long route names are
// looked up. The names of servers that start later may not resolve yet.
var (
	RouteNamesPoll = 5 * time.Second
	RouteNamesMax  = 2 * time.Minute
)

const (
	// SharedRouteNameWarning is logged when a route name resolves to more
	// addresses than the routes name servers.
	SharedRouteNameWarning = "The name of a cluster route resolves to several addresses. If they belong to different servers, some servers can end up " +
		"without a full connection to each other, and requests then fail while every server looks healthy. " +
		"List every server by its own name, or set cluster { pool_size: -1 } in the NATS config file of every server"
)

// WarnSharedRouteNames logs SharedRouteNameWarning once for each route name
// that resolves to several other servers, unless the routes name as many
// servers besides it. For every connection of a route, nats-server picks one
// address of the name at random. With route pooling a route has several
// connections, which can then reach different servers.
//
// The names may not resolve yet when the server starts, so they are looked up
// again until ctx ends or RouteNamesMax has passed. lookup is
// net.Resolver.LookupHost; own are the addresses of this machine.
func WarnSharedRouteNames(ctx context.Context, routes []*url.URL, own []netip.Addr, lookup func(context.Context, string) ([]string, error), warn func(msg string, args ...any)) {
	ctx, cancel := context.WithTimeout(ctx, RouteNamesMax)
	defer cancel()
	hosts := distinctHosts(routes)
	var names []string
	for _, u := range routes {
		name := u.Hostname()
		if _, err := netip.ParseAddr(name); err != nil && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	tick := time.NewTicker(RouteNamesPoll)
	defer tick.Stop()
	for len(names) > 0 {
		names = slices.DeleteFunc(names, func(name string) bool {
			addrs, err := lookup(ctx, name)
			if err != nil || ctx.Err() != nil {
				return false
			}
			others := otherServers(addrs, own)
			if others < 2 || hosts-1 >= others {
				return false
			}
			warn(SharedRouteNameWarning, "route_host", name, "addresses", others)
			return true
		})
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// otherServers estimates how many other servers addrs belong to. A server can
// have an IPv4 and an IPv6 address, so only the larger group counts.
func otherServers(addrs []string, own []netip.Addr) int {
	var v4, v6 int
	for _, a := range addrs {
		addr, err := netip.ParseAddr(a)
		if err != nil || addr.IsLoopback() || slices.Contains(own, addr.WithZone("").Unmap()) {
			continue
		}
		if addr.Unmap().Is4() {
			v4++
		} else {
			v6++
		}
	}
	return max(v4, v6)
}

// ownAddresses returns the addresses of this machine's interfaces, or none
// when they cannot be read.
func ownAddresses() []netip.Addr {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return nil
	}
	var own []netip.Addr
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok {
			if addr, ok := netip.AddrFromSlice(n.IP); ok {
				own = append(own, addr.Unmap())
			}
		}
	}
	return own
}
