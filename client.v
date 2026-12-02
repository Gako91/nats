module nats

import sync
import time

// PendingPublish tracks an in-flight async JetStream publish request.
struct PendingPublish {
	inbox      string
	subject    string
	callback   ?PublishAckCallback
	created_at time.Time // Time when the publish was sent
	timeout_ms i64       // milliseconds until timeout
	done       bool      // ACK (or timeout) received, callback queued
}

enum ConnState {
	disconnected
	connected
	reconnecting
	closing
	closed
}

// Client represents a connection to a NATS server.
// Use `connect()` or `connect_with_options()` to create one, and `close()`
// when done. A Client is safe to use from several threads: a background
// thread reads the connection, another writes it, and callbacks run on a
// third (dispatch) thread.
@[heap]
pub struct Client {
mut:
	// mu guards connection state, subscriptions, waiters and pending publishes.
	// Lock order: fmu -> mu -> wmu.
	mu        sync.Mutex
	state     ConnState
	transport Transport = NullTransport{}
	next_sid  int       = 1
	subs      map[string]Subscription
	// Messages of subscriptions created with subscribe(): read by next_msg()
	// and Subscription.next_msg().
	msgs              &MsgQueue = unsafe { nil }
	pending_publishes map[string]PendingPublish // reply subject -> async publish
	acks_changed      chan bool
	// Shared response inbox: one `<resp_prefix>*` subscription serves every
	// request() and publish_async() reply, each on its own `<resp_prefix><n>`.
	resp_mu      sync.Mutex
	resp_prefix  string
	resp_sid     string
	resp_seq     u64
	resp_waiters map[string]chan Msg
	// One waiter per PING sent, signaled in order by PONGs.
	pong_waiters []chan bool
	pings_out    int
	last_ping    time.Time
	// Outbound buffer, written to the socket by the flusher thread.
	wmu   sync.Mutex
	wbuf  []u8
	wkick chan bool
	// Held by the flusher while it writes, and by whoever replaces the transport.
	fmu sync.Mutex
	// Background threads
	dispatcher   &Dispatcher = unsafe { nil }
	reader_done  chan bool
	flusher_done chan bool
	timer_done   chan bool
	stop_timer   chan bool
	started      bool
pub mut:
	info ServerInfo
	opts Options
}

fn new_client(opts Options) &Client {
	mut nc := &Client{
		opts:         opts
		msgs:         new_msg_queue(opts.max_pending_msgs)
		acks_changed: chan bool{cap: 1}
		wkick:        chan bool{cap: 1}
		dispatcher:   new_dispatcher()
		reader_done:  chan bool{cap: 1}
		flusher_done: chan bool{cap: 1}
		timer_done:   chan bool{cap: 1}
		stop_timer:   chan bool{cap: 1}
	}
	nc.mu.init()
	nc.resp_mu.init()
	nc.wmu.init()
	nc.fmu.init()
	return nc
}

fn (mut nc Client) get_state() ConnState {
	nc.mu.lock()
	st := nc.state
	nc.mu.unlock()
	return st
}

fn (mut nc Client) is_closing() bool {
	st := nc.get_state()
	return st == .closing || st == .closed
}

// is_connected returns true while the client has a working connection
// (false while reconnecting and after close()).
pub fn (mut nc Client) is_connected() bool {
	return nc.get_state() == .connected
}

// server_info returns the latest INFO received from the server.
pub fn (mut nc Client) server_info() ServerInfo {
	nc.mu.lock()
	info := nc.info
	nc.mu.unlock()
	return info
}
