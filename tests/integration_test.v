module main

import nats
import os
import rand
import net.ssl
import time

const integration_env = 'NATS_INTEGRATION'
const integration_url_env = 'NATS_URL'

fn integration_enabled() bool {
	return os.getenv(integration_env) == '1'
}

fn integration_url() string {
	url := os.getenv(integration_url_env)
	if url == '' {
		return 'nats://127.0.0.1:4222'
	}
	return url
}

fn test_integration_connect_flush() {
	if !integration_enabled() {
		eprintln('skipping integration test; set ${integration_env}=1 to enable')
		return
	}

	mut nc := nats.connect(integration_url())!
	defer { nc.close() }
	nc.flush()!
	assert nc.info.version != ''
}

fn test_integration_no_responders() {
	if !integration_enabled() {
		eprintln('skipping integration test; set ${integration_env}=1 to enable')
		return
	}

	mut nc := nats.connect(integration_url())!
	defer { nc.close() }

	subject := 'v.integration.no_responder.${rand.ulid()}'
	nc.request_string(subject, 'ping', 2 * time.second) or {
		assert err.msg() == nats.err_no_responders
		return
	}
	assert false
}

fn test_integration_request_timeout_without_no_responders() {
	if !integration_enabled() {
		eprintln('skipping integration test; set ${integration_env}=1 to enable')
		return
	}

	mut nc := nats.connect_with_options(nats.Options{
		url:             integration_url()
		headers:         false
		no_responders:   false
		connect_timeout: 250 * time.millisecond
	})!
	defer { nc.close() }

	subject := 'v.integration.timeout.${rand.ulid()}'
	nc.request_string(subject, 'ping', 50 * time.millisecond) or {
		assert err.msg() == nats.err_request_timeout
		return
	}
	assert false
}

fn test_integration_publish_subscribe() {
	if !integration_enabled() {
		eprintln('skipping integration test; set ${integration_env}=1 to enable')
		return
	}

	mut nc := nats.connect(integration_url())!
	defer { nc.close() }

	subject := 'v.integration.${rand.ulid()}'
	sub := nc.subscribe(subject)!
	nc.flush()!

	nc.publish_string(subject, 'hello integration')!

	msg := nc.next_msg()!
	assert msg.sid == sub.sid
	assert msg.subject == subject
	assert msg.text() == 'hello integration'
}

struct AsyncAckState {
mut:
	acks   []nats.PubAck
	errors []string
}

struct CallbackCounter {
mut:
	disconnects int
	reconnects  int
}

fn test_integration_reconnect() {
	if !integration_enabled() {
		eprintln('skipping integration test; set ${integration_env}=1 to enable')
		return
	}

	mut counter := &CallbackCounter{}

	mut nc := nats.connect_with_options(nats.Options{
		url:                 integration_url()
		allow_reconnect:     true
		reconnect_time_wait: 10 * time.millisecond
		max_reconnects:      5
		on_disconnect:       fn [mut counter] (mut client nats.Client) {
			counter.disconnects++
		}
		on_reconnect:        fn [mut counter] (mut client nats.Client) {
			counter.reconnects++
		}
	})!
	defer { nc.close() }

	subject := 'v.integration.reconnect.${rand.ulid()}'
	sub := nc.subscribe(subject)!
	nc.flush()!

	// Verify that the connection is active and we can publish/receive
	nc.publish_string(subject, 'first message')!
	msg := nc.next_msg()!
	assert msg.text() == 'first message'

	// Simulate an unexpected connection loss: the background reader notices
	// it and reconnects, restoring the subscription.
	nc.disconnect_for_testing()!

	// Published while reconnecting: buffered, then sent on the new connection.
	nc.publish_string(subject, 'second message')!

	msg2 := sub.next_msg(5 * time.second)!
	assert msg2.text() == 'second message'
	assert msg2.sid == sub.sid

	// Callbacks run on the dispatch thread: wait for them.
	deadline := time.now().add(5 * time.second)
	for (counter.disconnects == 0 || counter.reconnects == 0) && time.now() < deadline {
		time.sleep(10 * time.millisecond)
	}
	assert counter.disconnects == 1
	assert counter.reconnects == 1
	assert nc.is_connected()
}

fn test_integration_jetstream_async_publish() {
	if !integration_enabled() {
		eprintln('skipping integration test; set ${integration_env}=1 to enable')
		return
	}

	mut nc := nats.connect(integration_url())!
	defer { nc.close() }

	mut js := nc.jetstream()

	stream_name := 'test_async_${rand.ulid()}'
	subject := 'test.async.${stream_name}'
	js.add_stream(nats.StreamConfig{
		name:     stream_name
		subjects: [subject]
	})!
	defer { js.delete_stream(stream_name) or {} }

	// Closures copy captured values: use a heap struct to collect results
	mut state := &AsyncAckState{}
	async_callback := fn [mut state] (mut c nats.Client, subject string, result nats.PublishResult) {
		if result.error_msg != '' {
			state.errors << result.error_msg
		} else {
			state.acks << result.ack
		}
	}

	js.publish_string_async(subject, 'test message', async_callback)!

	// Process incoming ACKs until none is pending
	js.publish_async_complete(5 * time.second)!

	assert state.errors.len == 0, 'callback had an error: ${state.errors}'
	assert state.acks.len == 1, 'callback was not invoked'
	assert state.acks[0].stream == stream_name, 'ack stream name mismatch'
	assert state.acks[0].seq > 0, 'ack seq should be > 0'
}

fn test_integration_jetstream_async_publish_multiple() {
	if !integration_enabled() {
		eprintln('skipping integration test; set ${integration_env}=1 to enable')
		return
	}

	mut nc := nats.connect(integration_url())!
	defer { nc.close() }

	mut js := nc.jetstream()

	stream_name := 'test_async_multi_${rand.ulid()}'
	subject := 'test.multi.${stream_name}'
	js.add_stream(nats.StreamConfig{
		name:     stream_name
		subjects: [subject]
	})!
	defer { js.delete_stream(stream_name) or {} }

	mut state := &AsyncAckState{}
	async_callback := fn [mut state] (mut c nats.Client, subject string, result nats.PublishResult) {
		if result.error_msg != '' {
			state.errors << result.error_msg
		} else {
			state.acks << result.ack
		}
	}

	for i := 0; i < 5; i++ {
		js.publish_string_async(subject, 'message ${i}', async_callback)!
	}
	assert js.publish_async_pending() == 5

	js.publish_async_complete(5 * time.second)!

	assert state.acks.len == 5, 'expected 5 acks, got ${state.acks.len}'
	assert state.errors.len == 0, 'expected no errors, got ${state.errors.len}: ${state.errors}'

	// Verify sequences are in order
	for i in 1 .. state.acks.len {
		assert state.acks[i].seq > state.acks[i - 1].seq, 'sequences not in order'
	}
}

fn test_integration_jetstream_pull_consumer() {
	if !integration_enabled() {
		eprintln('skipping integration test; set ${integration_env}=1 to enable')
		return
	}

	mut nc := nats.connect(integration_url())!
	defer { nc.close() }

	mut js := nc.jetstream()

	// Create a test stream
	stream_name := 'test_pull_${rand.ulid()}'
	subject := 'test.pull.${stream_name}'
	js.add_stream(nats.StreamConfig{
		name:     stream_name
		subjects: [subject]
	})!
	defer { js.delete_stream(stream_name) or {} }

	// Publish some test messages
	for i := 0; i < 5; i++ {
		js.publish_string(subject, 'message ${i}')!
	}

	// Create a pull consumer
	consumer_info := js.pull_consumer_create(stream_name, nats.PullConsumerOptions{
		filter_subject: subject
	}) or { panic('failed to create pull consumer: ${err}') }

	// Fetch messages using pull
	messages, errors := js.fetch(stream_name, consumer_info.name, nats.PullFetchOptions{
		batch:           5
		idle_timeout_ms: 2000
	}) or { panic('fetch failed: ${err}') }

	// Verify we got the messages
	assert messages.len == 5, 'expected 5 messages, got ${messages.len}'
	assert errors.len == 0, 'expected no errors, got ${errors.len}'

	// Verify message content
	for i := 0; i < 5; i++ {
		msg := messages[i]
		expected := 'message ${i}'
		actual := msg.text()
		assert actual == expected, 'expected "${expected}", got "${actual}"'
	}
}

fn test_integration_jetstream_ordered_consumer() {
	if !integration_enabled() {
		eprintln('skipping integration test; set ${integration_env}=1 to enable')
		return
	}

	mut nc := nats.connect(integration_url())!
	defer { nc.close() }

	mut js := nc.jetstream()

	// Create a test stream
	stream_name := 'test_ordered_${rand.ulid()}'
	subject := 'test.ordered.${stream_name}'
	js.add_stream(nats.StreamConfig{
		name:     stream_name
		subjects: [subject]
	})!
	defer { js.delete_stream(stream_name) or {} }

	// Publish messages in a specific order
	for i := 0; i < 3; i++ {
		js.publish_string(subject, 'ordered_${i}')!
	}

	mut oc := js.ordered_consumer(stream_name, nats.OrderedConsumerOptions{
		deliver_policy: .all
	})!
	defer { oc.close() }

	mut received_messages := []string{}
	for _ in 0 .. 3 {
		msg := oc.next(2 * time.second) or { break }
		received_messages << msg.text()
	}

	// Verify we got all messages in order
	assert received_messages.len == 3, 'expected 3 messages, got ${received_messages.len}'
	for i in 0 .. received_messages.len {
		expected := 'ordered_${i}'
		actual := received_messages[i]
		assert actual == expected, 'expected "${expected}", got "${actual}" at index ${i}'
	}
}

fn test_integration_jetstream_ordered_consumer_flow_control() {
	if !integration_enabled() {
		eprintln('skipping integration test; set ${integration_env}=1 to enable')
		return
	}

	mut nc := nats.connect(integration_url())!
	defer { nc.close() }
	mut js := nc.jetstream()

	stream_name := 'test_ordered_fc_${rand.ulid()}'
	subject := 'test.ordered_fc.${stream_name}'
	js.add_stream(nats.StreamConfig{
		name:     stream_name
		subjects: [subject]
		storage:  'memory'
	})!
	defer { js.delete_stream(stream_name) or {} }

	// Enough data (4 MB) for the server to send flow control requests: if they
	// were not answered, delivery would stall and next() would time out.
	total := 1000
	payload := []u8{len: 4096, init: `x`}
	for i in 0 .. total {
		js.publish_async(subject, payload, fn (mut c nats.Client, s string, r nats.PublishResult) {})!
		if i % 100 == 99 {
			js.publish_async_complete(5 * time.second)!
		}
	}
	js.publish_async_complete(5 * time.second)!

	// Heartbeat every 5s: if flow control requests were not answered, delivery
	// would stall until a heartbeat, so the read would take >= 5s.
	mut oc := js.ordered_consumer(stream_name, nats.OrderedConsumerOptions{
		flow_control_ms: 5000
	})!
	defer { oc.close() }
	sw := time.new_stopwatch()
	mut count := 0
	for count < total {
		oc.next(5 * time.second) or { break }
		count++
	}
	assert count == total, 'expected ${total} messages, got ${count}'
	assert oc.resets() == 0
	assert sw.elapsed() < 4 * time.second, 'delivery stalled (${sw.elapsed()}): flow control not answered?'
}

// Needs a server configured with `ping_interval: "1s"` and `ping_max: 2`
// (NATS_PING_URL). Without a background reader, a client that only publishes
// never answers the server's PINGs and is disconnected after ~3s.
fn test_integration_publish_only_client_answers_server_pings() {
	url := os.getenv('NATS_PING_URL')
	if !integration_enabled() || url == '' {
		eprintln('skipping: set ${integration_env}=1 and NATS_PING_URL to enable')
		return
	}
	mut counter := &CallbackCounter{}
	mut nc := nats.connect_with_options(nats.Options{
		url:             url
		allow_reconnect: false
		on_disconnect:   fn [mut counter] (mut client nats.Client) {
			counter.disconnects++
		}
	})!
	defer { nc.close() }
	for _ in 0 .. 40 {
		nc.publish_string('v.integration.ping', 'x')!
		time.sleep(100 * time.millisecond)
	}
	nc.flush()!
	assert nc.is_connected()
	assert counter.disconnects == 0
}

fn test_integration_concurrent_requests() {
	if !integration_enabled() {
		eprintln('skipping integration test; set ${integration_env}=1 to enable')
		return
	}
	subject := 'v.integration.echo.${rand.ulid()}'
	mut server := nats.connect(integration_url())!
	sub := server.subscribe(subject)!
	server.flush()!
	responder := spawn fn [mut server, sub] () {
		for {
			msg := sub.next_msg(5 * time.second) or { return }
			server.publish(msg.reply, msg.data) or {}
		}
	}()

	mut nc := nats.connect(integration_url())!
	defer { nc.close() }
	mut threads := []thread int{}
	for w in 0 .. 8 {
		threads << spawn fn [mut nc, subject] (w int) int {
			mut ok := 0
			for i in 0 .. 50 {
				body := 'w${w}-${i}'
				msg := nc.request_string(subject, body, 2 * time.second) or { continue }
				if msg.text() == body {
					ok++
				}
			}
			return ok
		}(w)
	}
	mut total := 0
	for n in threads.wait() {
		total += n
	}
	server.close()
	responder.wait()
	assert total == 400
}

// Needs a TLS server (NATS_TLS_URL). The certificate is not verified.
fn test_integration_tls_shared_connection() {
	url := os.getenv('NATS_TLS_URL')
	if !integration_enabled() || url == '' {
		eprintln('skipping: set ${integration_env}=1 and NATS_TLS_URL to enable')
		return
	}
	mut nc := nats.connect_with_options(nats.Options{
		url:        url
		tls_config: ssl.SSLConnectConfig{
			validate: false
		}
	})!
	defer { nc.close() }
	subject := 'v.integration.tls.${rand.ulid()}'
	sub := nc.subscribe(subject)!
	nc.flush()!

	// 4 threads publish while the reader receives on the same TLS session
	mut threads := []thread{}
	for w in 0 .. 4 {
		threads << spawn fn [mut nc, subject] (w int) {
			for i in 0 .. 500 {
				nc.publish_string(subject, 'w${w}-${i}') or { panic(err) }
			}
		}(w)
	}
	threads.wait()
	mut received := 0
	for received < 2000 {
		sub.next_msg(5 * time.second) or { break }
		received++
	}
	assert received == 2000

	// request/reply over TLS: no responders answers immediately
	nc.request_string('v.integration.tls.none.${rand.ulid()}', 'x', 2 * time.second) or {
		assert err.msg() == nats.err_no_responders
		return
	}
	assert false
}
