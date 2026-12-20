package client

import (
	"reflect"
	"testing"

	"github.com/imdea-software/swiftpaxos/state"
)

// 3 shards of 5 replicas (one per data center): a client whose closest
// replica is 7 (shard 1, data center 2) routes shard s to s*5 + 2.
func TestRoute(t *testing.T) {
	t.Setenv(routeEnv, "5")
	c := NewClient("", "", 0, false, true, false)
	c.replicas = make([]string, 15)
	c.ClosestId = 7
	c.setupRoute()
	if want := []int{2, 7, 12}; !reflect.DeepEqual(c.route, want) {
		t.Fatalf("route %v, want %v", c.route, want)
	}
	if got := c.ReplyFrom(); !reflect.DeepEqual(got, []int{2, 7, 12}) {
		t.Fatalf("ReplyFrom %v", got)
	}
	for k, want := range map[int64]int{0: 2, 4: 7, 5: 12, -1: 12} {
		if got := c.routeOf(state.Key(k)); got != want {
			t.Errorf("routeOf(%d) = %d, want %d", k, got, want)
		}
	}
	// a transaction goes to its first key's shard
	c.routeTxn([]state.Command{{Op: state.GUARD}, Incr(4, "f", 1), Incr(3, "f", 1)})
	if c.routeTo != 7 {
		t.Fatalf("routeTo %d, want 7", c.routeTo)
	}
}

func TestNoRoute(t *testing.T) {
	for _, env := range []string{"", "0", "15", "4"} {
		t.Setenv(routeEnv, env)
		c := NewClient("", "", 0, false, true, false)
		c.replicas = make([]string, 15)
		c.ClosestId = 7
		c.setupRoute()
		if c.route != nil || !reflect.DeepEqual(c.ReplyFrom(), []int{7}) {
			t.Fatalf("%q: route %v", env, c.route)
		}
	}
}
