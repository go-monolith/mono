package nats

import (
	"context"
	"net/url"
	"testing"
	"testing/synctest"
	"time"
)

func TestWaitSettled(t *testing.T) {
	// up returns a counter that goes up by one every step until it is max.
	up := func(step time.Duration, limit int) func() int {
		start := time.Now()
		return func() int { return min(int(time.Since(start)/step), limit) }
	}
	tests := []struct {
		name     string
		want     int           // servers named in the routes
		step     time.Duration // between two new routes
		routes   int           // final number of routes; every 4th is a new server
		min, max time.Duration
		settled  bool
	}{
		{"waits until no route is added", 3, 50 * time.Millisecond, 12, 850 * time.Millisecond, 900 * time.Millisecond, true},
		{"a server that is down ends it", 4, 50 * time.Millisecond, 12, routesSettleMax, routesSettleMax, false},
		{"routes that never settle end it", 3, 100 * time.Millisecond, 1000, routesSettleMax, routesSettleMax, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				routes := up(tt.step, tt.routes)
				start := time.Now()
				settled := waitSettled(context.Background(), tt.want, func() int { return routes() / 4 }, routes)
				if d := time.Since(start); d < tt.min || d > tt.max || settled != tt.settled {
					t.Errorf("waited %s, settled %v; want %s to %s, %v", d, settled, tt.min, tt.max, tt.settled)
				}
			})
		})
	}
	t.Run("the caller gives up", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			start := time.Now()
			settled := waitSettled(ctx, 1, func() int { return 0 }, func() int { return 0 })
			if d := time.Since(start); d != time.Second || settled {
				t.Errorf("waited %s, settled %v; want 1s, false", d, settled)
			}
		})
	})
}

func TestSettleRoutes_NothingToWaitFor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		settled := (&natsManager{}).SettleRoutes(context.Background())
		if d := time.Since(start); d != 0 || !settled {
			t.Errorf("waited %s without a server, settled %v; want no wait, true", d, settled)
		}
	})
}

func TestDistinctHosts(t *testing.T) {
	var routes []*url.URL
	for _, s := range []string{"nats://a:6222", "nats://u:p@a:6222", "nats://b:6222"} {
		u, err := url.Parse(s)
		if err != nil {
			t.Fatal(err)
		}
		routes = append(routes, u)
	}
	if n := distinctHosts(routes); n != 2 {
		t.Errorf("distinctHosts = %d, want 2", n)
	}
}
