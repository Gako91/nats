module nats

import rand
import time

// request sends a message and waits for a response (request-reply pattern).
// Replies come back on a shared response inbox, so a request costs a single
// round trip (no per-request SUB/flush/UNSUB). Safe to call from several
// threads at once.
// Returns err_request_timeout if no reply arrives in time, err_no_responders
// if no service listens on `subject`.
pub fn (mut nc Client) request(subject string, data []u8, timeout time.Duration) !Msg {
	reply := nc.new_resp_subject()!
	waiter := chan Msg{cap: 1}
	nc.mu.lock()
	nc.resp_waiters[reply] = waiter
	nc.mu.unlock()
	defer {
		nc.mu.lock()
		nc.resp_waiters.delete(reply)
		nc.mu.unlock()
	}
	nc.publish_with_reply(subject, reply, data)!
	select {
		msg := <-waiter {
			if msg.is_no_responders() {
				return error(err_no_responders)
			}
			return msg
		}
		timeout {
			return error(err_request_timeout)
		}
	}
	return error(err_request_timeout)
}

// request_string sends a string request and waits for a response.
// Convenience wrapper around request() that converts string to bytes.
pub fn (mut nc Client) request_string(subject string, data string, timeout time.Duration) !Msg {
	return nc.request(subject, data.bytes(), timeout)
}

pub fn new_inbox() string {
	return '_INBOX.${rand.ulid()}'
}

// new_resp_subject returns a fresh reply subject on the shared response inbox,
// subscribing to `<prefix>*` the first time. The subscription is part of
// nc.subs, so it is restored automatically after a reconnect.
fn (mut nc Client) new_resp_subject() !string {
	nc.resp_mu.lock()
	defer {
		nc.resp_mu.unlock()
	}
	nc.mu.lock()
	if nc.resp_prefix == '' {
		nc.resp_prefix = '${new_inbox()}.'
	}
	has_sub := nc.resp_sid != '' && nc.resp_sid in nc.subs
	prefix := nc.resp_prefix
	nc.mu.unlock()
	if !has_sub {
		sub := nc.subscribe_private('${prefix}*')!
		nc.mu.lock()
		nc.resp_sid = sub.sid
		nc.mu.unlock()
	}
	nc.mu.lock()
	nc.resp_seq++
	seq := nc.resp_seq
	nc.mu.unlock()
	return '${prefix}${seq}'
}
