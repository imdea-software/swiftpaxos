package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/imdea-software/swiftpaxos/client"
	"github.com/imdea-software/swiftpaxos/config"
	"github.com/imdea-software/swiftpaxos/dlog"
	"github.com/imdea-software/swiftpaxos/master"
	"github.com/imdea-software/swiftpaxos/replica/defs"
	"github.com/imdea-software/swiftpaxos/swift"
)

var (
	confs        = flag.String("config", "", "Deployment config `file` (required)")
	latency      = flag.String("latency", "", "Latency config `file`")
	logFile      = flag.String("log", "", "Path to the log `file`")
	machineAlias = flag.String("alias", "", "An `alias` of this participant")
	machineType  = flag.String("run", "server", "Run a `participant`, which is either a server (or replica), a client or a master")
	nservers     = flag.Int("nservers", 0, "Number of replica servers (override the configuration file)")
	maddr        = flag.String("maddr", "", "Address of the master node (override the configuration file)")
	protocol     = flag.String("protocol", "", "Protocol to run. Overwrites `protocol` field of the config file")
	thrifty      = flag.String("thrifty", "", "Use the thrifty variation of the protocol)")
	quorum       = flag.String("quorum", "", "Quorum config `file`")
	port         = flag.String("port", "", "`Port` to listen clients (for a replica)")
	leaderAddr   = flag.String("leader", "", "`Address` of the leader")
	addr         = flag.String("addr", "", "IP addr to use for a replica (override the configuration file)") // FIXME
	shardSize    = flag.Int("replicasPerShard", 0, "Number of replicas per shard, for sharded protocols such as Janus (override the configuration file)")
	accordOpt    = flag.String("accordOptimise", "", "Accord: fast-path optimisation of §B.1, none, local or all (override the configuration file)")
	accordDl     = flag.String("accordDeadline", "", "Accord: deadline-ordered delivery of contended PreAccepts, on, off or a fixed one-way latency (override the configuration file)")
	accordBl     = flag.String("accordBacklog", "", "Accord: backlog execution, off, hash or a position in the shards (override the configuration file)")
	accordOs     = flag.String("accordOneShot", "", "Accord: execution of one-shot transactions by the replicas, sync, nosync or off (override the configuration file)")
)

func main() {
	flag.Parse()

	if *confs == "" {
		flag.Usage()
		os.Exit(1)
	}

	c, err := config.Read(*confs, *machineAlias)
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}

	if *protocol != "" {
		c.Protocol = *protocol
	}
	if *shardSize != 0 {
		c.ReplicasPerShard = *shardSize
	}
	if *accordOpt != "" {
		c.AccordOptimise = *accordOpt
	}
	if *accordDl != "" {
		c.AccordDeadline = *accordDl
	}
	if *accordBl != "" {
		c.AccordBacklog = *accordBl
	}
	if *accordOs != "" {
		c.AccordOneShot = *accordOs
	}
	defs.LatencyConf = *latency

	if *maddr != "" {
		c.MasterAddr = *maddr
	}

	if *addr != "" {
		c.Addr = *addr
	}

	if *thrifty != "" {
		c.Thrifty, _ = strconv.ParseBool(*thrifty)
	}

	switch *machineType {
	case "replica":
		fallthrough
	case "server":
		c.MachineType = config.ReplicaMachine
	case "client":
		c.MachineType = config.ClientMachine
	case "master":
		c.MachineType = config.MasterMachine
	default:
		fmt.Println("Unknown participant type")
		flag.Usage()
		os.Exit(1)
	}

	c.Quorum = *quorum
	if *port != "" {
		c.Port, _ = strconv.Atoi(*port)
	}

	if *leaderAddr != "" {
		l := *leaderAddr
		c.Leader = &l
	}

	run(c)
}

func run(c *config.Config) {
	switch c.MachineType {
	case config.MasterMachine:
		runMaster(c)
	case config.ClientMachine:
		runClient(c, true)
	case config.ReplicaMachine:
		runReplica(c, dlog.New(*logFile, true))
	}
}

func runMaster(c *config.Config) {
	if *nservers == 0 {
		*nservers = len(c.ReplicaAddrs)
	}
	m := master.New(*nservers, c.MasterPort, c.Leader, c.Protocol, dlog.New(*logFile, true))
	m.Run()
}

func runClient(c *config.Config, verbose bool) {
	var wg sync.WaitGroup
	for i := 0; i < c.Clones+1; i++ {
		wg.Add(1)
		go func(i int) {
			runSingleClient(c, i, verbose)
			wg.Done()
		}(i)
	}
	wg.Wait()
}

func runSingleClient(c *config.Config, i int, verbose bool) {
	var l *dlog.Logger
	if i == 0 {
		l = dlog.New(*logFile, verbose)
	} else {
		f := *logFile
		if f == "" {
			f = "client_"
		}
		l = dlog.New(f+strconv.Itoa(i), verbose)
		// TODO: remove if already exists
	}

	switch strings.ToLower(c.Protocol) {
	case "swiftpaxos":
	case "fastpaxos":
		c.Fast = true
		c.WaitClosest = true
	case "curp":
		c.Fast = false
		c.Leaderless = true
		c.WaitClosest = true
	case "n2paxos":
		c.Fast = true
		c.WaitClosest = true
	case "epaxos":
		c.Leaderless = true
		c.Fast = false
	case "janus", "accord":
		c.Leaderless = true
		c.Fast = false
	case "paxos":
		c.WaitClosest = false
		c.Fast = false
	}

	server := c.Proxy.ProxyOf(c.ClientAddrs[c.Alias])
	server = c.ReplicaAddrs[server]
	cl := client.NewClientLog(server, c.MasterAddr, c.MasterPort, c.Fast, c.Leaderless, verbose, l)
	b := client.NewBufferClient(cl, c.Reqs, c.CommandSize, c.Conflicts, c.Writes, int64(c.Key))
	if c.Pipeline {
		b.Pipeline(c.Syncs, int32(c.Pendings))
	}
	if err := b.Connect(); err != nil {
		log.Fatal(err)
	}
	if p := strings.ToLower(c.Protocol); p == "janus" || p == "accord" {
		for _, r := range b.ReplyFrom() {
			b.WaitReplies(r)
		}
		b.LoopTxn(c.TxnSize)
	} else if p == "swiftpaxos" {
		cl := swift.NewClient(b, len(c.ReplicaAddrs))
		if cl == nil {
			return
		}
		cl.Loop()
	} else {
		waitFrom := b.LeaderId
		if b.Fast || b.Leaderless || c.WaitClosest {
			waitFrom = b.ClosestId
		}
		b.WaitReplies(waitFrom)
		b.Loop()
	}
}
