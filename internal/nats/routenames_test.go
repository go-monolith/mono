package nats

import (
	"context"
	"errors"
	"net/netip"
	"net/url"
	"testing"
	"testing/synctest"
)

func TestWarnSharedRouteNames(t *testing.T) {
	own := []netip.Addr{netip.MustParseAddr("10.0.0.1")}
	shared := map[string][]string{"mono": {"10.0.0.1", "10.0.0.2", "10.0.0.3"}}
	tests := []struct {
		name   string
		routes []string
		addrs  map[string][]string
		after  int // failed lookups before a name resolves
		want   int
	}{
		{"one name for all servers", []string{"mono:6222"}, shared, 0, 1},
		{"resolves later", []string{"mono:6222"}, shared, 3, 1},
		{"the same name twice", []string{"mono:6222", "mono:6222"}, shared, 0, 1},
		{"never resolves", []string{"other:6222"}, shared, 0, 0},
		{"a name for each server", []string{"a:6222", "b:6222"}, map[string][]string{"a": {"10.0.0.1"}, "b": {"10.0.0.2"}}, 0, 0},
		{"two servers", []string{"mono:6222"}, map[string][]string{"mono": {"10.0.0.1", "10.0.0.2"}}, 0, 0},
		{"IPv4 and IPv6 of one server", []string{"b:6222"}, map[string][]string{"b": {"10.0.0.2", "fd00::2"}}, 0, 0},
		{"every server also by its own name", []string{"mono:6222", "a:6222", "b:6222"},
			map[string][]string{"mono": shared["mono"], "a": {"10.0.0.2"}, "b": {"10.0.0.3"}}, 0, 0},
		{"addresses", []string{"10.0.0.2:6222", "10.0.0.3:6222"}, nil, 0, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var routes []*url.URL
				for _, r := range tt.routes {
					routes = append(routes, &url.URL{Scheme: "nats", Host: r})
				}
				lookups, warnings := 0, 0
				WarnSharedRouteNames(context.Background(), routes, own, func(_ context.Context, name string) ([]string, error) {
					if lookups++; lookups <= tt.after || tt.addrs[name] == nil {
						return nil, errors.New("no such host")
					}
					return tt.addrs[name], nil
				}, func(string, ...any) { warnings++ })
				if warnings != tt.want {
					t.Errorf("%d warnings, want %d", warnings, tt.want)
				}
			})
		})
	}
}

// TestWarnSharedRouteNames_Stopped: the check ends with its context and then
// logs nothing.
func TestWarnSharedRouteNames_Stopped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	WarnSharedRouteNames(ctx, []*url.URL{{Host: "mono:6222"}}, nil, func(context.Context, string) ([]string, error) {
		cancel()
		return []string{"10.0.0.2", "10.0.0.3"}, nil
	}, func(string, ...any) { t.Error("warned after the end") })
}
