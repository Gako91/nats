module nats

// publish sends a message to the given subject.
// The message is buffered and written by a background thread: publish()
// returns before it reaches the server. Use flush() to wait until the server
// has processed it.
// Returns error if subject is invalid, the client is closed, the message
// exceeds the server's max_payload, or the outbound buffer is full.
pub fn (mut nc Client) publish(subject string, data []u8) ! {
	nc.publish_with_reply(subject, '', data)!
}

// publish_string sends a string message to the given subject.
// Convenience wrapper around publish() that converts string to bytes.
pub fn (mut nc Client) publish_string(subject string, data string) ! {
	nc.publish(subject, data.bytes())!
}

// publish_with_reply sends a message with a reply subject.
// Used for request-reply patterns: the reply subject is where responses will be sent.
// Set reply='' for normal pub/sub (same as publish()).
pub fn (mut nc Client) publish_with_reply(subject string, reply string, data []u8) ! {
	validate_subject(subject)!
	if reply != '' {
		validate_subject(reply)!
	}
	nc.mu.lock()
	max_payload := nc.info.max_payload
	nc.mu.unlock()
	if max_payload > 0 && data.len > max_payload {
		return error(err_max_payload(data.len, max_payload))
	}
	header := if reply == '' {
		'PUB ${subject} ${data.len}${crlf}'
	} else {
		'PUB ${subject} ${reply} ${data.len}${crlf}'
	}
	mut frame := []u8{cap: header.len + data.len + 2}
	frame << header.bytes()
	frame << data
	frame << crlf.bytes()
	nc.send(frame)!
}
