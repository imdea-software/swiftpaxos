package accord

import (
	"bufio"
	"bytes"
	"io"
	"sync"
	"time"

	"github.com/imdea-software/swiftpaxos/replica/defs"
	fastrpc "github.com/imdea-software/swiftpaxos/rpc"
)

// The event loop neither marshals nor writes messages: replica.SendMsg would
// take the replica's lock and make a system call for every message. It queues
// each message in the outbox of its destination, and a goroutine per peer
// marshals what accumulated and writes it in one call. A message must not be
// modified once sent (they are built for the send, or carry slices that are
// only read afterwards). Client replies go to another goroutine, which flushes
// each client connection once per batch.

type queued struct {
	code uint8
	m    fastrpc.Serializable
	due  time.Time // with linkDelay: when it may be written
}

// linkDelay (tests) delays the messages from one replica to another, to
// simulate the latencies between data centres in one process.
var linkDelay func(from, to int32) time.Duration

// outbox holds the messages to a peer not yet written.
type outbox struct {
	mu    sync.Mutex
	q     []queued // being filled by the event loop
	spare []queued
	kick  chan struct{}
}

func newOutbox() *outbox {
	return &outbox{kick: make(chan struct{}, 1)}
}

// put queues a message (event loop).
func (o *outbox) put(code uint8, m fastrpc.Serializable, due time.Time) {
	o.mu.Lock()
	o.q = append(o.q, queued{code, m, due})
	o.mu.Unlock()
	select {
	case o.kick <- struct{}{}:
	default:
	}
}

// flusher marshals and writes the messages to peer p, until shutdown.
func (r *Replica) flusher(p int32, o *outbox) {
	var buf bytes.Buffer
	for range o.kick {
		if r.Shutdown {
			return
		}
		o.mu.Lock()
		q := o.q
		o.q = o.spare[:0]
		o.mu.Unlock()
		for i := range q {
			if !q[i].due.IsZero() {
				if d := time.Until(q[i].due); d > 0 {
					r.write(p, &buf) // what is due, then wait for the next one
					time.Sleep(d)
				}
			}
			buf.WriteByte(q[i].code)
			q[i].m.Marshal(&buf)
			q[i] = queued{}
		}
		r.write(p, &buf)
		o.mu.Lock()
		o.spare = q[:0]
		o.mu.Unlock()
	}
}

// write sends the content of buf to peer p, and empties it.
func (r *Replica) write(p int32, buf *bytes.Buffer) {
	if buf.Len() == 0 {
		return
	}
	r.M.Lock()
	if w := r.PeerWriters[p]; w != nil {
		w.Write(buf.Bytes())
		w.Flush()
	}
	r.M.Unlock()
	buf.Reset()
}

// tickMsg is a tick of the replica's timer, delivered as a message.
type tickMsg struct{}

func (tickMsg) Marshal(io.Writer)         {}
func (tickMsg) Unmarshal(io.Reader) error { return nil }
func (tickMsg) New() fastrpc.Serializable { return tickMsg{} }

// clientReply is a reply to a client, and the connection to send it on.
type clientReply struct {
	rep *defs.ProposeReplyTS
	w   *bufio.Writer
}

// replier writes the replies to clients: it takes every reply waiting,
// writes them, then flushes each connection once.
func (r *Replica) replier() {
	dirty := make(map[*bufio.Writer]struct{})
	for c := range r.replies {
		r.M.Lock()
		c.rep.Marshal(c.w)
		dirty[c.w] = struct{}{}
		for more := true; more; {
			select {
			case c = <-r.replies:
				c.rep.Marshal(c.w)
				dirty[c.w] = struct{}{}
			default:
				more = false
			}
		}
		for w := range dirty {
			w.Flush()
			delete(dirty, w)
		}
		r.M.Unlock()
		if r.Shutdown {
			return
		}
	}
}
