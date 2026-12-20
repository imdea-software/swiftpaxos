package accord

import (
	"bufio"
	"bytes"
	"io"
	"sync"

	"github.com/imdea-software/swiftpaxos/replica/defs"
	fastrpc "github.com/imdea-software/swiftpaxos/rpc"
)

// The event loop does not write to the network: replica.SendMsg would take
// the replica's lock and make a system call for every message. It marshals
// each message into the outbox of its destination, and a goroutine per peer
// writes what accumulated in one call. Client replies go to another goroutine,
// which flushes each client connection once per batch.

// outbox holds the messages to a peer not yet written.
type outbox struct {
	mu    sync.Mutex
	buf   *bytes.Buffer // being filled by the event loop
	spare *bytes.Buffer
	kick  chan struct{}
}

func newOutbox() *outbox {
	return &outbox{buf: new(bytes.Buffer), spare: new(bytes.Buffer), kick: make(chan struct{}, 1)}
}

// put marshals a message into the outbox (event loop).
func (o *outbox) put(code uint8, m fastrpc.Serializable) {
	o.mu.Lock()
	o.buf.WriteByte(code)
	m.Marshal(o.buf)
	o.mu.Unlock()
	select {
	case o.kick <- struct{}{}:
	default:
	}
}

// flusher writes the outbox of peer p to its connection, until shutdown.
func (r *Replica) flusher(p int32, o *outbox) {
	for range o.kick {
		if r.Shutdown {
			return
		}
		o.mu.Lock()
		b := o.buf
		o.buf = o.spare
		o.mu.Unlock()
		if b.Len() > 0 {
			r.M.Lock()
			if w := r.PeerWriters[p]; w != nil {
				w.Write(b.Bytes())
				w.Flush()
			}
			r.M.Unlock()
		}
		b.Reset()
		o.mu.Lock()
		o.spare = b
		o.mu.Unlock()
	}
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
