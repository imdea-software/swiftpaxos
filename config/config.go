package config

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Error struct {
	errs    []error
	field   string
	comment string
}

func (err *Error) Error() string {
	s := ""
	if err.field != "" {
		s = "field: " + err.field + " --"
	}
	for _, err := range err.errs {
		if err != nil {
			if s != "" {
				s += "\n"
			}
			s += "\t" + err.Error()
		}
	}
	if err.comment != "" {
		if s != "" {
			s += "\n"
		}
		s += "\t" + err.comment
	}
	return s
}

func Err(field, comment string, errs ...error) *Error {
	return &Error{
		errs:    errs,
		field:   field,
		comment: comment,
	}
}

type Machine int

const (
	ClientMachine = iota
	ReplicaMachine
	MasterMachine
)

type Config struct {
	Protocol string

	Alias       string
	MachineType Machine
	Addr        string
	Port        int

	// associates client/replica alias with the address
	ClientAddrs  map[string]string
	ReplicaAddrs map[string]string

	// -- master info --
	MasterAlias string
	MasterPort  int
	MasterAddr  string

	// -- replica info --
	// do not execute client commands
	Noop bool
	// epaxos thrifty mode
	Thrifty bool
	// optimized reads (when available)
	Optread    bool
	Leaderless bool
	// number of replicas per shard (0: every replica replicates everything)
	ReplicasPerShard int
	// number of operations per transaction (janus clients)
	TxnSize int
	// Accord: use of the fast-path optimisation of §B.1 (none, local or all;
	// empty: local, as the Java implementation)
	AccordOptimise string
	// Accord: deadline-ordered delivery of contended PreAccepts (on, off, or
	// a fixed one-way latency such as 120ms; empty: on, as the Java image)
	AccordDeadline string
	// Accord: backlog execution, i.e. the designated replicas that execute
	// the transactions of contended keys (off, hash, or a position in the
	// shards; empty: position 0, as the Java image)
	AccordBacklog string
	// Accord: execution of one-shot transactions by every replica, with a
	// barrier across their shards (sync, the default if empty) or without
	// (nosync); off: by their coordinator, as the other transactions (and as
	// the Java image)
	AccordOneShot string
	// replicas send replies directly to clients
	Fast bool
	// address of the leader or nil
	// this is ignored by Swift, as it uses its own quorum configuration file
	// TODO: it would be better if we could use an alias instead of the address
	Leader *string

	// -- client info --
	// number of client requests
	Reqs int
	// duration during which a client run
	RunTime time.Duration
	// ratio of writes
	Writes int
	// conflict ratio
	Conflicts int
	// the size of payload
	CommandSize int
	// number of clones of each client
	Clones int
	// wait reply from the closest replica
	WaitClosest bool
	Pipeline    bool
	// when pipelining the frequency of syncs
	Syncs int
	// when pipelining the maximal number of pending commands
	Pendings int
	// Hot key for this set of clients
	Key int

	// quorum config file
	Quorum string

	Proxy *ProxyInfo
	//latency *LatencyTable
}

func Read(filename, alias string) (*Config, error) {
	defaultPort := 7070

	c := &Config{
		ClientAddrs:  make(map[string]string),
		ReplicaAddrs: make(map[string]string),
		Alias:        alias,
		Port:         defaultPort,
	}

	f, err := os.Open(filename)
	if err != nil {
		return c, err
	}
	defer f.Close()

	var (
		apply           = true
		readingMaster   = false
		readingClients  = false
		readingReplicas = false
	)

	s := bufio.NewScanner(f)
	for s.Scan() {
		txt := strings.ToLower(s.Text())
		words := strings.Fields(txt)
		if len(words) < 1 {
			continue
		}
		switch words[0] {
		case "//":
			continue
		case "--":
			if len(words) < 2 {
				return c, Err("", "expecting [Replicas | Clients | Master | Apply | Stop | Proxy] after --")
			}
			apply = true
			readingMaster = false
			readingClients = false
			readingReplicas = false
			switch strings.ToLower(words[1]) {
			case "master":
				readingMaster = true
			case "clients":
				readingClients = true
			case "replicas":
				readingReplicas = true
			case "apply":
				if len(words) < 4 || words[2] != "to" {
					return c, Err("-- Apply", "Missing argument")
				}
				if words[3] != alias {
					apply = false
				}
			case "stop":
				apply = true
			case "proxy":
				c.Proxy = ReadProxyInfo(c, s, "---")
			}
		default:
			if !apply {
				continue
			}
			var (
				ok  = false
				err error
			)
			switch strings.Split(words[0], ":")[0] {
			case "masterport":
				c.MasterPort, err = expectInt(words)
				ok = true
			case "port":
				c.Port, err = expectInt(words)
				ok = true
			case "reqs":
				c.Reqs, err = expectInt(words)
				ok = true
			case "writes":
				c.Writes, err = expectInt(words)
				ok = true
			case "conflicts":
				c.Conflicts, err = expectInt(words)
				ok = true
			case "commandSize":
				c.CommandSize, err = expectInt(words)
				ok = true
			case "clones":
				c.Clones, err = expectInt(words)
				ok = true
			case "protocol":
				c.Protocol, err = expectString(words)
				ok = true
			case "runtime":
				c.RunTime, err = expectDuration(words)
				ok = true
			case "noop":
				c.Noop, err = expectBool(words)
				ok = true
			case "thrifty":
				c.Thrifty, err = expectBool(words)
				ok = true
			case "txnsize":
				c.TxnSize, err = expectInt(words)
				ok = true
			case "replicaspershard":
				c.ReplicasPerShard, err = expectInt(words)
				ok = true
			case "accordoptimise":
				c.AccordOptimise, err = expectString(words)
				ok = true
			case "accorddeadline":
				c.AccordDeadline, err = expectString(words)
				ok = true
			case "accordbacklog":
				c.AccordBacklog, err = expectString(words)
				ok = true
			case "accordoneshot":
				c.AccordOneShot, err = expectString(words)
				ok = true
			case "optread":
				c.Optread, err = expectBool(words)
				ok = true
			case "leaderless":
				c.Leaderless, err = expectBool(words)
				ok = true
			case "leader":
				leader, readErr := expectString(words)
				c.Leader, err = &leader, readErr
				if !strings.Contains(*c.Leader, ":") {
					*c.Leader = fmt.Sprintf("%s:%d", *c.Leader, defaultPort)
				}
				ok = true
			case "fast":
				c.Fast, err = expectBool(words)
				ok = true
			case "waitclosest":
				c.WaitClosest, err = expectBool(words)
				ok = true
			case "pipeline":
				c.Pipeline, err = expectBool(words)
				ok = true
			case "pendings":
				c.Pendings, err = expectInt(words)
				ok = true
			case "key":
				c.Key, err = expectInt(words)
				ok = true
			case "commandsize":
				c.CommandSize, err = expectInt(words)
				ok = true
			}
			if ok {
				readingMaster = false
				readingClients = false
				readingReplicas = false
				if err != nil {
					return c, err
				}
			} else if !strings.HasPrefix(words[0], "//") {
				addr := ""
				a, err := expectString(words)
				if err == nil {
					addr = a
				}
				if readingMaster {
					c.MasterAlias = words[0]
					c.MasterAddr = addr
				} else if readingReplicas {
					c.ReplicaAddrs[words[0]] = addr
				} else if readingClients {
					c.ClientAddrs[words[0]] = addr
				}
			}
		}
	}

	return c, nil
}

func (c *Config) MapClientToIP(client, ip string) {
	if _, exists := c.ClientAddrs[client]; exists {
		c.ClientAddrs[client] = ip
	}
}

func (c *Config) MapReplicaToIP(replica, ip string) {
	if _, exists := c.ReplicaAddrs[replica]; exists {
		c.ReplicaAddrs[replica] = ip
	}
}

func expectInt(ws []string) (int, error) {
	return expect(ws, strconv.Atoi, 0)
}

func expectString(ws []string) (string, error) {
	return expect(ws, func(s string) (string, error) {
		return s, nil
	}, "")
}

func expectBool(ws []string) (bool, error) {
	return expect(ws, strconv.ParseBool, false)
}

func expectDuration(ws []string) (time.Duration, error) {
	return expect(ws, func(s string) (time.Duration, error) {
		if s == "none" {
			return time.Duration(0), nil
		}
		return time.ParseDuration(s)
	}, time.Duration(0))
}

type expectRet interface {
	int | string | bool | time.Duration
}

func expect[R expectRet](ws []string, f func(string) (R, error), none R) (R, error) {
	if ws == nil || len(ws) < 1 {
		return none, Err("", "Missing field")
	}
	if len(ws) < 2 || strings.HasPrefix(ws[1], "//") {
		return none, Err(ws[0], "Missing argument")
	}
	i, err := f(ws[1])
	if err != nil {
		return i, Err(ws[0], "Invalid argument", err)
	}
	return i, nil
}

// ShardSize returns the number of replicas per shard for n replicas in total.
func (c *Config) ShardSize(n int) int {
	if c.ReplicasPerShard <= 0 || c.ReplicasPerShard > n {
		return n
	}
	return c.ReplicasPerShard
}

// NumShards returns the number of shards for n replicas in total, or an error
// if n is not a multiple of the shard size.
func (c *Config) NumShards(n int) (int, error) {
	k := c.ShardSize(n)
	if k == 0 || n%k != 0 {
		return 0, fmt.Errorf("%d replicas cannot be split in shards of %d", n, k)
	}
	return n / k, nil
}
