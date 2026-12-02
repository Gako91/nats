module nats

import json2
import time

// subscribe creates a subscription to a subject.
// Messages are read with nc.next_msg() (any subscription) or sub.next_msg(timeout).
// Subject patterns: 'order.create' (exact), 'order.>' (all subjects under order), 'order.*' (one level).
pub fn (mut nc Client) subscribe(subject string) !Subscription {
	return nc.queue_subscribe(subject, '')
}

// queue_subscribe creates a subscription in a queue group.
// All subscribers in the same queue group will receive messages in a load-balanced fashion
// (each message goes to one random subscriber). Use this for worker pools or load distribution.
// Pass empty string for queue to create a regular (non-queue) subscription.
pub fn (mut nc Client) queue_subscribe(subject string, queue string) !Subscription {
	return nc.add_subscription(subject, queue, false)
}

// subscribe_private creates a subscription with its own message queue: its
// messages are never returned by nc.next_msg(), only by sub.next_msg().
// Used internally by fetch(), ordered consumers and the response inbox.
fn (mut nc Client) subscribe_private(subject string) !Subscription {
	return nc.add_subscription(subject, '', true)
}

fn (mut nc Client) add_subscription(subject string, queue string, private bool) !Subscription {
	validate_subject(subject)!
	if queue.contains(' ') {
		return error('queue group must not contain spaces')
	}
	nc.mu.lock()
	if nc.state == .closing || nc.state == .closed {
		nc.mu.unlock()
		return error(err_connection_closed)
	}
	sid := nc.next_sid.str()
	nc.next_sid++
	sub := Subscription{
		subject: subject
		queue:   queue
		sid:     sid
		nc:      nc
		q:       if private { new_msg_queue(nc.opts.max_pending_msgs) } else { unsafe { nil } }
	}
	// Registered before the SUB is sent, so the reader can route the first message.
	nc.subs[sid] = sub
	nc.mu.unlock()
	nc.send(sub_line(sub).bytes()) or {
		nc.mu.lock()
		nc.subs.delete(sid)
		nc.mu.unlock()
		return err
	}
	return sub
}

// unsubscribe stops listening on a subscription.
// Messages already buffered for this subscription are discarded.
pub fn (mut nc Client) unsubscribe(sub Subscription) ! {
	nc.mu.lock()
	nc.subs.delete(sub.sid)
	nc.mu.unlock()
	if sub.q != unsafe { nil } {
		mut q := sub.q
		q.close()
	} else {
		nc.msgs.remove_sid(sub.sid)
	}
	nc.send('UNSUB ${sub.sid}${crlf}'.bytes())!
}

// next_msg waits for the next message of any subscription created with
// subscribe() / queue_subscribe(). Blocks until a message arrives; returns
// err_connection_closed once the client is closed and no message is left.
// Use next_msg_timeout() to bound the wait.
pub fn (mut nc Client) next_msg() !Msg {
	return nc.msgs.pop('', -1)
}

// next_msg_timeout is next_msg() with a timeout: returns err_timeout if no
// message arrives within `timeout`.
pub fn (mut nc Client) next_msg_timeout(timeout time.Duration) !Msg {
	return nc.msgs.pop('', timeout)
}

// next_msg waits up to `timeout` for the next message of this subscription.
// Returns err_timeout if none arrives, err_connection_closed after close().
pub fn (sub Subscription) next_msg(timeout time.Duration) !Msg {
	if sub.q != unsafe { nil } {
		mut q := sub.q
		return q.pop('', timeout)
	}
	if sub.nc == unsafe { nil } {
		return error('nats: subscription is not attached to a client')
	}
	mut q := sub.nc.msgs
	return q.pop(sub.sid, timeout)
}

// ack_result turns the reply to an async publish into a PublishResult.
fn ack_result(subject string, msg Msg) PublishResult {
	if msg.is_no_responders() {
		return PublishResult{
			error_msg: 'JetStream publish error: no stream matches subject ${subject}'
		}
	}
	decoded := json2.decode[PubAck](msg.text()) or {
		return PublishResult{
			error_msg: 'JetStream publish error: invalid ACK: ${err}'
		}
	}
	if decoded.error.code != 0 || decoded.error.err_code != 0 || decoded.error.description != '' {
		return PublishResult{
			error_msg: 'JetStream publish error: ${decoded.error.description}'
		}
	}
	return PublishResult{
		ack: decoded
	}
}

// queue_ack schedules the callback of an async publish on the dispatch
// thread. The pending entry is removed after the callback ran, so
// publish_async_complete() returns only once callbacks are done.
fn (mut nc Client) queue_ack(pending PendingPublish, reply string, result PublishResult) {
	nc.dispatcher.push(Job{
		kind:    .publish_ack
		ack_cb:  pending.callback
		subject: pending.subject
		result:  result
		reply:   reply
	})
}

// expire_publishes fails async publishes whose ACK did not arrive in time.
// Called by the timer thread.
fn (mut nc Client) expire_publishes() {
	mut expired := map[string]PendingPublish{}
	nc.mu.lock()
	for reply, pending in nc.pending_publishes {
		if !pending.done && time.since(pending.created_at) > pending.timeout_ms * time.millisecond {
			expired[reply] = pending
		}
	}
	for reply, pending in expired {
		nc.pending_publishes[reply] = PendingPublish{
			...pending
			done: true
		}
	}
	nc.mu.unlock()
	for reply, pending in expired {
		nc.queue_ack(pending, reply, PublishResult{
			error_msg: 'JetStream publish timeout: no ACK received within ${pending.timeout_ms}ms'
		})
	}
}
