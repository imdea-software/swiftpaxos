package main

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"strings"
	"time"

	"github.com/imdea-software/swiftpaxos/accord"
	"github.com/imdea-software/swiftpaxos/config"
	"github.com/imdea-software/swiftpaxos/curp"
	"github.com/imdea-software/swiftpaxos/dlog"
	"github.com/imdea-software/swiftpaxos/epaxos"
	"github.com/imdea-software/swiftpaxos/fastpaxos"
	"github.com/imdea-software/swiftpaxos/janus"
	"github.com/imdea-software/swiftpaxos/n2paxos"
	"github.com/imdea-software/swiftpaxos/paxos"
	"github.com/imdea-software/swiftpaxos/replica/defs"
	"github.com/imdea-software/swiftpaxos/swift"
)

func runReplica(c *config.Config, logger *dlog.Logger) {
	port := c.Port

	log.Println("Server starting on port %d", port)
	maddr := fmt.Sprintf("%s:%d", c.MasterAddr, c.MasterPort)
	addr := c.Addr
	if c.Addr == "" {
		addr = c.ReplicaAddrs[c.Alias]
	}
	replicaId, nodeList, isLeader := registerWithMaster(addr, maddr, port)
	f := (len(nodeList) - 1) / 2
	log.Printf("Tolerating %d max. failures\n", f)

	log.Printf("Starting %s replica... Config: %+v\n", strings.ToLower(c.Protocol), c)
	switch strings.ToLower(c.Protocol) {
	case "swiftpaxos":
		swift.MaxDescRoutines = 100
		rep := swift.New(c.Alias, replicaId, nodeList, !c.Noop,
			c.Optread, true, false, 1, f, c, logger, nil)
		rpc.Register(rep)
	case "curp":
		curp.MaxDescRoutines = 100
		rep := curp.New(c.Alias, replicaId, nodeList, !c.Noop,
			1, f, true, c, logger)
		rpc.Register(rep)
	case "fastpaxos":
		rep := fastpaxos.New(c.Alias, replicaId, nodeList, !c.Noop, f, c, logger)
		rpc.Register(rep)
	case "n2paxos":
		rep := n2paxos.New(c.Alias, replicaId, nodeList, !c.Noop, 1, f, c, logger)
		rpc.Register(rep)
	case "paxos":
		rep := paxos.New(c.Alias, replicaId, nodeList, isLeader, f, c, logger)
		rpc.Register(rep)
	case "janus":
		log.Println("Starting Janus replica...")
		shards, err := c.NumShards(len(nodeList))
		if err != nil {
			log.Fatal(err)
		}
		size := c.ShardSize(len(nodeList))
		log.Printf("Janus replica %d: shard %d of %d (%d replicas per shard)", replicaId, replicaId/size, shards, size)
		rep := janus.New(c.Alias, replicaId, nodeList, size, c, logger)
		rpc.Register(rep)
	case "accord":
		shards, err := c.NumShards(len(nodeList))
		if err != nil {
			log.Fatal(err)
		}
		size := c.ShardSize(len(nodeList))
		log.Printf("Accord replica %d: shard %d of %d (%d replicas per shard), optimisation %q, deadline delivery %q, backlog execution %q, one-shot execution %q", replicaId, replicaId/size, shards, size, c.AccordOptimise, c.AccordDeadline, c.AccordBacklog, c.AccordOneShot)
		rep := accord.New(c.Alias, replicaId, nodeList, size, c, logger)
		rpc.Register(rep)
	case "epaxos":
		rep := epaxos.New(c.Alias, replicaId, nodeList, !c.Noop, false, false, 0, false, f, c, logger)
		rpc.Register(rep)
	}

	rpc.HandleHTTP()
	l, err := net.Listen("tcp", fmt.Sprintf(":%d", port+1000))
	if err != nil {
		log.Fatal("listen error:", err)
	}
	http.Serve(l, nil)
}

func registerWithMaster(addr, mAddr string, port int) (int, []string, bool) {
	var reply defs.RegisterReply
	args := &defs.RegisterArgs{
		Addr: addr,
		Port: port,
	}
	log.Printf("connecting to: %v", mAddr)

	for {
		mcli, err := rpc.DialHTTP("tcp", mAddr)
		if err == nil {
			for {
				// TODO: This is an active wait...
				err = mcli.Call("Master.Register", args, &reply)
				if err == nil {
					if reply.Ready {
						break
					}
					time.Sleep(4)
				} else {
					log.Printf("%v", err)
				}
			}
			break
		} else {
			log.Printf("%v", err)
		}
		time.Sleep(4)
	}

	return reply.ReplicaId, reply.NodeList, reply.IsLeader
}
