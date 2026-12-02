module nats

import json2
import time

// PubAck is the acknowledgment returned when publishing to a JetStream stream.
pub struct PubAck {
pub:
	// stream: name of the stream that stored the message
	stream string
	// seq: sequence number of the message in the stream (for replay/ordering)
	seq u64
	// duplicate: true if this message was previously published (idempotent re-delivery)
	duplicate bool
	// error: if set, an error occurred during publish
	error ApiError
}

// PublishResult encapsulates the result of an async JetStream publish.
// Either ack is populated (success) or error_msg is non-empty (failure).
pub struct PublishResult {
pub:
	ack       PubAck
	error_msg string
}

// publish sends a message to a JetStream stream with persistent acknowledgment.
// Unlike plain publish(), this waits for the server to confirm message storage.
// Returns a PubAck with the stream name and sequence number, or error if publish fails.
pub fn (mut js JetStream) publish(subject string, data []u8) !PubAck {
	ack_msg := js.nc.request(subject, data, 5 * time.second)!
	ack := json2.decode[PubAck](ack_msg.text())!
	if ack.error.code != 0 || ack.error.err_code != 0 || ack.error.description != '' {
		return error('JetStream publish failed: ${ack.error.description}')
	}
	return ack
}

// publish_string sends a string message to a JetStream stream with persistent acknowledgment.
// Convenience wrapper around publish() that converts string to bytes.
pub fn (mut js JetStream) publish_string(subject string, data string) !PubAck {
	return js.publish(subject, data.bytes())
}

// publish_async sends a message to a JetStream stream without waiting for the ACK.
// `callback` runs on the client's dispatch thread when the ACK arrives, or
// with a timeout error after Options.publish_async_timeout. Use
// publish_async_complete() to wait until every callback has run.
pub fn (mut js JetStream) publish_async(subject string, data []u8, callback PublishAckCallback) ! {
	reply := js.nc.new_resp_subject()!
	// Registered before publishing so a fast ACK always finds its entry.
	js.nc.mu.lock()
	js.nc.pending_publishes[reply] = PendingPublish{
		inbox:      reply
		subject:    subject
		callback:   callback
		created_at: time.now()
		timeout_ms: js.nc.opts.publish_async_timeout.milliseconds()
	}
	js.nc.mu.unlock()
	js.nc.publish_with_reply(subject, reply, data) or {
		js.nc.mu.lock()
		js.nc.pending_publishes.delete(reply)
		js.nc.mu.unlock()
		return err
	}
}

// publish_async_complete waits until every pending async publish has
// completed (its callback has run) or `timeout` elapses.
pub fn (mut js JetStream) publish_async_complete(timeout time.Duration) ! {
	deadline := time.now().add(timeout)
	for {
		n := js.publish_async_pending()
		if n == 0 {
			return
		}
		remaining := deadline - time.now()
		if remaining <= 0 {
			return error('nats: ${n} async publish(es) still pending after ${timeout}')
		}
		wait := if remaining < queue_poll { remaining } else { queue_poll }
		select {
			_ := <-js.nc.acks_changed {
			}
			wait {
			}
		}
	}
}

// publish_async_pending returns the number of async publishes whose callback
// has not run yet.
pub fn (mut js JetStream) publish_async_pending() int {
	js.nc.mu.lock()
	n := js.nc.pending_publishes.len
	js.nc.mu.unlock()
	return n
}

// publish_string_async is a convenience wrapper around publish_async that converts string to bytes.
pub fn (mut js JetStream) publish_string_async(subject string, data string, callback PublishAckCallback) ! {
	return js.publish_async(subject, data.bytes(), callback)
}
