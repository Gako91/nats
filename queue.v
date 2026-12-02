module nats

import sync
import time

// Longest a waiter sleeps before re-checking a queue. Several threads may wait
// on one queue (e.g. sub.next_msg() for different subscriptions on the shared
// queue) and one notification wakes only one of them.
const queue_poll = 50 * time.millisecond

// MsgQueue is a bounded, thread-safe FIFO of messages filled by the reader
// thread and drained by application threads.
@[heap]
struct MsgQueue {
mut:
	mu      sync.Mutex
	items   []Msg
	notify  chan bool
	closed  bool
	limit   int
	dropped u64
}

fn new_msg_queue(limit int) &MsgQueue {
	mut q := &MsgQueue{
		notify: chan bool{cap: 1}
		limit:  if limit > 0 { limit } else { default_max_pending_msgs }
	}
	q.mu.init()
	return q
}

// push appends a message. Returns false if the queue is closed or full (the
// message is dropped: slow consumer).
fn (mut q MsgQueue) push(msg Msg) bool {
	q.mu.lock()
	if q.closed || q.items.len >= q.limit {
		if !q.closed {
			q.dropped++
		}
		q.mu.unlock()
		return false
	}
	q.items << msg
	q.mu.unlock()
	select {
		q.notify <- true {
		}
		else {
		}
	}
	return true
}

// pop removes and returns the oldest message, or the oldest one of
// subscription `sid` when sid is not empty. A negative timeout waits until a
// message arrives or the queue is closed.
fn (mut q MsgQueue) pop(sid string, timeout time.Duration) !Msg {
	deadline := if timeout >= 0 { time.now().add(timeout) } else { time.Time{} }
	for {
		q.mu.lock()
		for i, msg in q.items {
			if sid == '' || msg.sid == sid {
				q.items.delete(i)
				q.mu.unlock()
				return msg
			}
		}
		closed := q.closed
		q.mu.unlock()
		if closed {
			return error(err_connection_closed)
		}
		mut wait := queue_poll
		if timeout >= 0 {
			remaining := deadline - time.now()
			if remaining <= 0 {
				return error(err_timeout)
			}
			if remaining < wait {
				wait = remaining
			}
		}
		select {
			_ := <-q.notify {
			}
			wait {
			}
		}
	}
	return error(err_timeout)
}

// remove_sid discards the buffered messages of one subscription.
fn (mut q MsgQueue) remove_sid(sid string) {
	q.mu.lock()
	q.items = q.items.filter(it.sid != sid)
	q.mu.unlock()
}

fn (mut q MsgQueue) len() int {
	q.mu.lock()
	n := q.items.len
	q.mu.unlock()
	return n
}

// close wakes every waiter; buffered messages can still be popped.
fn (mut q MsgQueue) close() {
	q.mu.lock()
	q.closed = true
	q.mu.unlock()
	select {
		q.notify <- true {
		}
		else {
		}
	}
}
