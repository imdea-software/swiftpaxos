package client

import (
	"os"
	"strconv"

	"github.com/imdea-software/swiftpaxos/state"
)

// Routing to the home shard (the sharded leaderless protocols, Janus and
// Accord).  Replicas [s*k, (s+1)*k) form shard s, with one replica in each
// data center in the same order (swiftpaxos/cluster.sh of the evaluation), so
// the client's data center holds replica s*k + d of shard s, where
// d = ClosestId mod k.  With routing on, a command or transaction is sent to
// the replica of its first key's shard in the client's data center, which
// coordinates it; without it, everything goes to ClosestId.  With Accord, a
// transaction whose keys are all on its coordinator's shard then takes the
// smaller fast quorum (accordOptimise = local).
//
// Routing is enabled by the environment variable SWIFTPAXOS_ROUTE_SHARDSIZE,
// set to k, the number of replicas per shard: the YCSB binding has no other
// way to configure the client library.
const routeEnv = "SWIFTPAXOS_ROUTE_SHARDSIZE"

func (c *Client) setupRoute() {
	k, _ := strconv.Atoi(os.Getenv(routeEnv))
	N := len(c.replicas)
	if k <= 0 || !c.Leaderless || c.Fast || c.ClosestId < 0 || N%k != 0 || N/k < 2 {
		return
	}
	d := c.ClosestId % k
	c.route = make([]int, N/k)
	for s := range c.route {
		c.route[s] = s*k + d
	}
	c.Printf("routing to the home shard: shard s -> replica %v", c.route)
}

// routeOf returns the replica that coordinates a command on key k.
func (c *Client) routeOf(k state.Key) int {
	m := int64(len(c.route))
	return c.route[int(((int64(k)%m)+m)%m)]
}

// routeTxn sets the destination of the next proposal: the home shard of the
// first key of txn.
func (c *Client) routeTxn(txn []state.Command) {
	if c.route == nil {
		return
	}
	for i := range txn {
		if state.HasKey(txn[i].Op) {
			c.routeTo = c.routeOf(txn[i].K)
			return
		}
	}
}

// ReplyFrom returns the replicas whose replies the client must read
// (WaitReplies on each).
func (c *Client) ReplyFrom() []int {
	if c.route != nil {
		return append([]int(nil), c.route...)
	}
	return []int{c.ClosestId}
}
