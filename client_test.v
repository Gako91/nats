module nats

import sync
import time

// ===== Fake server =====

// MockHandler gets each command the client sends (protocol line + payload)
// and returns the bytes the fake server answers with.
type MockHandler = fn (line string, payload string) string

// MockTransport is a fake NATS server behind the Transport interface.
// It answers PING with PONG (unless no_pong) and passes every command to
// `handler`. read() blocks up to 20ms, like a socket with a read timeout.
@[heap]
struct MockTransport {
mut:
	mu      sync.Mutex
	rx      []u8
	tx      []u8
	shut    bool
	closed  bool
	no_pong bool
	handler ?MockHandler
}

fn (mut m MockTransport) read(mut buf []u8) !int {
	deadline := time.now().add(20 * time.millisecond)
	for {
		m.mu.lock()
		if m.rx.len > 0 {
			n := copy(mut buf, m.rx)
			m.rx = m.rx[n..].clone()
			m.mu.unlock()
			return n
		}
		shut := m.shut
		m.mu.unlock()
		if shut {
			return error('mock: connection shut down')
		}
		if time.now() > deadline {
			return error('net: op timed out')
		}
		time.sleep(time.millisecond)
	}
	return 0
}

fn (mut m MockTransport) write(data []u8) ! {
	m.mu.lock()
	m.tx << data
	no_pong := m.no_pong
	m.mu.unlock()
	mut reply := ''
	mut i := 0
	text := data.bytestr()
	for i < text.len {
		end := text.index_after('\r\n', i) or { break }
		line := text[i..end]
		i = end + 2
		mut payload := ''
		if line.starts_with('PUB ') || line.starts_with('HPUB ') {
			n := line.all_after_last(' ').int()
			payload = text[i..i + n]
			i += n + 2
		}
		if line == 'PING' && !no_pong {
			reply += 'PONG\r\n'
		}
		if h := m.handler {
			reply += h(line, payload)
		}
	}
	if reply != '' {
		m.push(reply)
	}
}

fn (mut m MockTransport) set_read_timeout(_ time.Duration) {}

fn (mut m MockTransport) shutdown() {
	m.mu.lock()
	m.shut = true
	m.mu.unlock()
}

fn (mut m MockTransport) close() {
	m.mu.lock()
	m.closed = true
	m.mu.unlock()
}

// push makes the fake server send `data` to the client.
fn (mut m MockTransport) push(data string) {
	m.mu.lock()
	m.rx << data.bytes()
	m.mu.unlock()
}

fn (mut m MockTransport) sent() string {
	m.mu.lock()
	s := m.tx.bytestr()
	m.mu.unlock()
	return s
}

// wait_sent waits until the client has written `needle`.
fn (mut m MockTransport) wait_sent(needle string) bool {
	deadline := time.now().add(2 * time.second)
	for time.now() < deadline {
		if m.sent().contains(needle) {
			return true
		}
		time.sleep(2 * time.millisecond)
	}
	return false
}

// mock_client returns a connected client (background threads running) wired
// to a fake server. The shared response inbox prefix is fixed: replies go to
// _INBOX.t.1, _INBOX.t.2, ...
fn mock_client_opts(opts Options, handler ?MockHandler) (&Client, &MockTransport) {
	mut o := opts
	o.allow_reconnect = false
	mut nc := new_client(o)
	mut mt := &MockTransport{
		handler: handler
	}
	mt.mu.init()
	nc.transport = mt
	nc.state = .connected
	nc.last_ping = time.now()
	nc.resp_prefix = '_INBOX.t.'
	mut r := FrameReader{
		t: mt
	}
	nc.start(mut r)
	return nc, mt
}

fn mock_client(handler ?MockHandler) (&Client, &MockTransport) {
	return mock_client_opts(Options{}, handler)
}

fn msg_frame(subject string, sid string, data string) string {
	return 'MSG ${subject} ${sid} ${data.len}\r\n${data}\r\n'
}

fn hmsg_frame(subject string, sid string, reply string, headers string) string {
	r := if reply == '' { '' } else { '${reply} ' }
	return 'HMSG ${subject} ${sid} ${r}${headers.len} ${headers.len}\r\n${headers}\r\n'
}

// reply_of returns the reply subject of a "PUB <subject> <reply> <n>" line.
fn reply_of(line string) string {
	parts := line.split(' ')
	return if parts.len == 4 { parts[2] } else { '' }
}

// ===== Core =====

fn test_server_ping_answered_without_application_reads() {
	mut nc, mut mt := mock_client(none)
	defer { nc.close() }
	mt.push('PING\r\n')
	assert mt.wait_sent('PONG\r\n')
}

fn test_flush() {
	mut nc, mut mt := mock_client(none)
	defer { nc.close() }
	nc.publish_string('foo', 'hello')!
	nc.flush()!
	assert mt.sent().contains('PUB foo 5\r\nhello\r\nPING\r\n')
}

fn test_flush_timeout() {
	mut nc, mut mt := mock_client_opts(Options{ flush_timeout: 50 * time.millisecond }, none)
	defer { nc.close() }
	mt.no_pong = true
	nc.flush() or {
		assert err.msg().contains('flush timed out')
		return
	}
	assert false
}

fn test_concurrent_publishes() {
	mut nc, mut mt := mock_client(none)
	defer { nc.close() }
	mut threads := []thread{}
	for w in 0 .. 4 {
		threads << spawn fn [mut nc] (w int) {
			for i in 0 .. 500 {
				nc.publish_string('foo', 'w${w}-${i}') or { panic(err) }
			}
		}(w)
	}
	threads.wait()
	nc.flush()!
	out := mt.sent()
	assert out.count('PUB foo ') == 2000
	// frames are never interleaved
	for w in 0 .. 4 {
		assert out.contains('w${w}-499\r\n')
	}
}

fn test_max_payload_checked_before_buffering() {
	mut nc, mut mt := mock_client(none)
	defer { nc.close() }
	nc.info.max_payload = 4
	nc.publish_string('foo', 'hello') or {
		assert err.msg().contains('max_payload')
		nc.flush()!
		assert !mt.sent().contains('PUB foo')
		return
	}
	assert false
}

// ===== Subscriptions =====

fn test_next_msg_and_sub_next_msg() {
	mut nc, mut mt := mock_client(none)
	defer { nc.close() }
	a := nc.subscribe('a')!
	b := nc.subscribe('b')!
	mt.push(msg_frame('a', a.sid, 'a1') + msg_frame('b', b.sid, 'b1') + msg_frame('a', a.sid, 'a2'))
	// sub.next_msg() takes the first message of its own subscription
	assert b.next_msg(time.second)!.text() == 'b1'
	// nc.next_msg() returns the others in arrival order
	assert nc.next_msg()!.text() == 'a1'
	assert nc.next_msg_timeout(time.second)!.text() == 'a2'
	nc.next_msg_timeout(20 * time.millisecond) or {
		assert err.msg() == err_timeout
		return
	}
	assert false
}

fn test_messages_for_unknown_sid_are_dropped() {
	mut nc, mut mt := mock_client(none)
	defer { nc.close() }
	sub := nc.subscribe('foo')!
	mt.push(msg_frame('late', '99', 'late') + msg_frame('foo', sub.sid, 'ok'))
	assert nc.next_msg_timeout(time.second)!.text() == 'ok'
}

fn test_unsubscribe_discards_buffered_messages() {
	mut nc, mut mt := mock_client(none)
	defer { nc.close() }
	a := nc.subscribe('a')!
	b := nc.subscribe('b')!
	mt.push(msg_frame('a', a.sid, 'a1') + msg_frame('b', b.sid, 'b1'))
	b.next_msg(time.second)!
	mt.push(msg_frame('b', b.sid, 'b2'))
	time.sleep(50 * time.millisecond)
	nc.unsubscribe(a)!
	assert nc.next_msg_timeout(time.second)!.text() == 'b2'
	assert mt.wait_sent('UNSUB ${a.sid}\r\n')
}

fn test_slow_consumer_drops_and_reports() {
	mut errors := &ErrorLog{}
	mut nc, mut mt := mock_client_opts(Options{
		max_pending_msgs: 2
		on_error:         fn [mut errors] (mut c Client, msg string) {
			errors.mu.lock()
			errors.items << msg
			errors.mu.unlock()
		}
	}, none)
	defer { nc.close() }
	sub := nc.subscribe('foo')!
	mut frames := ''
	for i in 0 .. 5 {
		frames += msg_frame('foo', sub.sid, 'm${i}')
	}
	mt.push(frames)
	assert wait_until(fn [mut errors] () bool {
		return errors.len() == 3
	})
	assert errors.get(0).contains('slow consumer')
	assert nc.next_msg_timeout(time.second)!.text() == 'm0'
	assert nc.next_msg_timeout(time.second)!.text() == 'm1'
}

// ===== Request / reply =====

fn test_request_keeps_messages_of_other_subscriptions() {
	// sid 1 = 'foo', sid 2 = shared response inbox (created by the request)
	mut nc, mut mt := mock_client(fn (line string, payload string) string {
		if line.starts_with('PUB svc ') {
			return msg_frame('foo', '1', 'hello') + msg_frame(reply_of(line), '2', 'ack')
		}
		return ''
	})
	defer { nc.close() }
	sub := nc.subscribe('foo')!
	reply := nc.request_string('svc', 'ping', time.second)!
	assert reply.text() == 'ack'
	first := nc.next_msg_timeout(time.second)!
	assert first.sid == sub.sid
	assert first.text() == 'hello'
	out := mt.sent()
	assert out.contains('SUB _INBOX.t.* 2\r\n')
	assert out.contains('PUB svc _INBOX.t.1 4\r\n')
	// single round trip: no PING/flush and no UNSUB per request
	assert !out.contains('PING')
	assert !out.contains('UNSUB')
}

fn test_requests_share_one_inbox() {
	mut nc, mut mt := mock_client(fn (line string, payload string) string {
		if line.starts_with('PUB svc ') {
			return msg_frame(reply_of(line), '1', 're:${payload}')
		}
		return ''
	})
	defer { nc.close() }
	assert nc.request_string('svc', 'a', time.second)!.text() == 're:a'
	assert nc.request_string('svc', 'b', time.second)!.text() == 're:b'
	assert mt.sent().count('SUB ') == 1
}

fn test_request_drops_stale_reply() {
	mut nc, mut mt := mock_client(fn (line string, payload string) string {
		if line.starts_with('PUB svc ') && payload == 'second' {
			// late reply to the first (timed out) request, then the real one
			return msg_frame('_INBOX.t.1', '1', 'late') + msg_frame(reply_of(line), '1', 'r2')
		}
		return ''
	})
	defer { nc.close() }
	nc.request_string('svc', 'first', 30 * time.millisecond) or {
		assert err.msg() == err_request_timeout
	}
	assert nc.request_string('svc', 'second', time.second)!.text() == 'r2'
	nc.next_msg_timeout(30 * time.millisecond) or { return }
	assert false, 'stale reply leaked to next_msg()'
}

fn test_request_no_responders() {
	mut nc, _ := mock_client(fn (line string, payload string) string {
		if line.starts_with('PUB svc ') {
			return hmsg_frame(reply_of(line), '1', '', 'NATS/1.0 503\r\n\r\n')
		}
		return ''
	})
	defer { nc.close() }
	nc.request_string('svc', 'ping', time.second) or {
		assert err.msg() == err_no_responders
		return
	}
	assert false
}

fn test_request_timeout() {
	mut nc, _ := mock_client(none)
	defer { nc.close() }
	nc.request_string('svc', 'ping', 50 * time.millisecond) or {
		assert err.msg() == err_request_timeout
		assert nc.is_connected()
		return
	}
	assert false
}

fn test_concurrent_requests() {
	mut nc, _ := mock_client(fn (line string, payload string) string {
		if line.starts_with('PUB svc ') {
			return msg_frame(reply_of(line), '1', 're:${payload}')
		}
		return ''
	})
	defer { nc.close() }
	mut threads := []thread int{}
	for w in 0 .. 8 {
		threads << spawn fn [mut nc] (w int) int {
			mut ok := 0
			for i in 0 .. 25 {
				body := 'w${w}-${i}'
				msg := nc.request_string('svc', body, 2 * time.second) or { continue }
				if msg.text() == 're:${body}' {
					ok++
				}
			}
			return ok
		}(w)
	}
	results := threads.wait()
	mut total := 0
	for r in results {
		total += r
	}
	assert total == 200
}

// ===== Close =====

fn test_close_flushes_and_stops() {
	mut closed := &ErrorLog{}
	mut nc, mut mt := mock_client_opts(Options{
		on_close: fn [mut closed] (mut c Client) {
			closed.mu.lock()
			closed.items << 'closed'
			closed.mu.unlock()
		}
	}, none)
	sub := nc.subscribe('foo')!
	mt.push(msg_frame('foo', sub.sid, 'kept'))
	assert sub.next_msg(time.second)!.text() == 'kept'
	nc.publish_string('foo', 'last')!
	sw := time.new_stopwatch()
	nc.close()
	assert sw.elapsed() < 500 * time.millisecond
	assert mt.sent().contains('PUB foo 4\r\nlast\r\n')
	assert closed.len() == 1
	assert !nc.is_connected()
	nc.publish_string('foo', 'x') or { assert err.msg() == err_connection_closed }
	nc.next_msg() or {
		assert err.msg() == err_connection_closed
		return
	}
	assert false
}

fn test_close_from_a_callback() {
	mut nc, _ := mock_client(fn (line string, payload string) string {
		if line.starts_with('PUB orders ') {
			return msg_frame(reply_of(line), '1', '{"stream":"S","seq":1}')
		}
		return ''
	})
	mut js := nc.jetstream()
	js.publish_string_async('orders', 'x', fn (mut c Client, subject string, r PublishResult) {
		c.close()
	})!
	assert wait_until(fn [mut nc] () bool {
		return !nc.is_connected()
	})
}

// ===== Async publish =====

struct AckLog {
mut:
	mu      sync.Mutex
	results []string
}

fn (mut l AckLog) add(s string) {
	l.mu.lock()
	l.results << s
	l.mu.unlock()
}

fn (mut l AckLog) all() []string {
	l.mu.lock()
	r := l.results.clone()
	l.mu.unlock()
	return r
}

struct ErrorLog {
mut:
	mu    sync.Mutex
	items []string
}

fn (mut l ErrorLog) len() int {
	l.mu.lock()
	n := l.items.len
	l.mu.unlock()
	return n
}

fn (mut l ErrorLog) get(i int) string {
	l.mu.lock()
	s := l.items[i]
	l.mu.unlock()
	return s
}

fn wait_until(cond fn () bool) bool {
	deadline := time.now().add(2 * time.second)
	for time.now() < deadline {
		if cond() {
			return true
		}
		time.sleep(2 * time.millisecond)
	}
	return false
}

fn ack_handler(line string, payload string) string {
	reply := reply_of(line)
	if !reply.starts_with('_INBOX.t.') {
		return ''
	}
	if line.starts_with('PUB nostream ') {
		return hmsg_frame(reply, '1', '', 'NATS/1.0 503\r\n\r\n')
	}
	if line.starts_with('PUB slow ') {
		return ''
	}
	seq := reply.all_after_last('.')
	return msg_frame(reply, '1', '{"stream":"S","seq":${seq}}')
}

fn test_publish_async_callbacks_run_without_application_reads() {
	mut nc, mut mt := mock_client(ack_handler)
	defer { nc.close() }
	mut js := nc.jetstream()
	mut log := &AckLog{}
	cb := fn [mut log] (mut nc Client, subject string, r PublishResult) {
		if r.error_msg != '' {
			log.add('${subject}:err')
		} else {
			log.add('${subject}:${r.ack.seq}')
		}
	}
	js.publish_string_async('a', 'x', cb)!
	js.publish_string_async('b', 'y', cb)!
	js.publish_string_async('nostream', 'z', cb)!
	// No next_msg()/flush(): the background threads deliver the ACKs.
	assert wait_until(fn [mut log] () bool {
		return log.all().len == 3
	})
	assert log.all() == ['a:1', 'b:2', 'nostream:err']
	assert js.publish_async_pending() == 0
	out := mt.sent()
	assert out.count('SUB ') == 1 // shared inbox only
	assert !out.contains('PING')
}

fn test_publish_async_complete() {
	mut nc, _ := mock_client(ack_handler)
	defer { nc.close() }
	mut js := nc.jetstream()
	mut log := &AckLog{}
	for _ in 0 .. 50 {
		js.publish_string_async('a', 'x', fn [mut log] (mut nc Client, subject string, r PublishResult) {
			log.add('${r.ack.seq}')
		})!
	}
	js.publish_async_complete(2 * time.second)!
	// complete() returns once every callback has run
	assert log.all().len == 50
	assert js.publish_async_pending() == 0
}

fn test_publish_async_timeout() {
	mut nc, _ := mock_client_opts(Options{ publish_async_timeout: 10 * time.millisecond },
		ack_handler)
	defer { nc.close() }
	mut js := nc.jetstream()
	mut log := &AckLog{}
	js.publish_string_async('slow', 'x', fn [mut log] (mut nc Client, subject string, r PublishResult) {
		log.add(r.error_msg)
	})!
	js.publish_async_complete(2 * time.second)!
	assert log.all().len == 1
	assert log.all()[0].contains('timeout')
}

fn test_publish_async_complete_timeout() {
	mut nc, _ := mock_client(ack_handler)
	defer { nc.close() }
	mut js := nc.jetstream()
	js.publish_string_async('slow', 'x', fn (mut c Client, subject string, r PublishResult) {})!
	js.publish_async_complete(30 * time.millisecond) or {
		assert err.msg().contains('1 async publish(es) still pending')
		return
	}
	assert false
}

// ===== Fetch =====

fn test_fetch_keeps_messages_of_other_subscriptions() {
	// sid 1 = 'foo', sid 2 = fetch inbox
	mut nc, mut mt := mock_client(fn (line string, payload string) string {
		if line.contains('CONSUMER.MSG.NEXT.ORDERS.worker') {
			return msg_frame('foo', '1', 'hello') + msg_frame('orders.new', '2', 'm1') +
				msg_frame('orders.new', '2', 'm2')
		}
		return ''
	})
	defer { nc.close() }
	nc.subscribe('foo')!
	mut js := nc.jetstream_with_prefix('\$JS.hub.API')
	msgs, errs := js.fetch('ORDERS', 'worker', PullFetchOptions{ batch: 2 })!
	assert errs.len == 0
	assert msgs.map(it.text()) == ['m1', 'm2']
	assert mt.sent().contains('PUB \$JS.hub.API.CONSUMER.MSG.NEXT.ORDERS.worker ')
	assert nc.next_msg_timeout(time.second)!.text() == 'hello'
}

fn test_fetch_status_handling() {
	for status, want_errs in {
		'404 No Messages': 0
		'400 Bad Request': 1
	} {
		mut nc, _ := mock_client(fn [status] (line string, payload string) string {
			if line.contains('CONSUMER.MSG.NEXT') {
				return hmsg_frame('x', '1', '', 'NATS/1.0 ${status}\r\n\r\n')
			}
			return ''
		})
		mut js := nc.jetstream()
		msgs, errs := js.fetch('ORDERS', 'worker', PullFetchOptions{ batch: 5 })!
		nc.close()
		assert msgs.len == 0
		assert errs.len == want_errs, status
		if want_errs > 0 {
			assert errs[0].msg().contains(status)
		}
	}
}

fn test_pull_request_json() {
	assert pull_request_json(PullFetchOptions{ batch: 5, idle_timeout_ms: 2000 }) == '{"batch":5,"expires":2000000000}'
	assert pull_request_json(PullFetchOptions{ batch: 1, idle_timeout_ms: 0, max_bytes: 64 }) == '{"batch":1,"max_bytes":64}'
}

// ===== Ordered consumer =====

fn js_msg(sid string, cseq u64, sseq u64, data string) string {
	reply := '\$JS.ACK.S.C.1.${sseq}.${cseq}.1700000000000000000.0'
	return 'MSG orders ${sid} ${reply} ${data.len}\r\n${data}\r\n'
}

// OrderedScript plays a JetStream server for one ordered consumer. Delivery
// inbox sids: 1 for the first consumer, 3 after a reset (2 is the shared
// response inbox).
@[heap]
struct OrderedScript {
mut:
	mu      sync.Mutex
	creates int
	first   string // messages delivered by consumer C1
	second  string // messages delivered by consumer C2 (after a reset)
}

fn (mut o OrderedScript) handle(line string, payload string) string {
	reply := reply_of(line)
	if line.contains('CONSUMER.CREATE') {
		o.mu.lock()
		o.creates++
		n := o.creates
		o.mu.unlock()
		info := '{"stream_name":"S","name":"C${n}"}'
		data := if n == 1 { o.first } else { o.second }
		return msg_frame(reply, '2', info) + data
	}
	if line.contains('CONSUMER.DELETE') {
		return msg_frame(reply, '2', '{"success":true}')
	}
	return ''
}

fn ordered_client(mut script OrderedScript) (&Client, &MockTransport) {
	return mock_client(fn [mut script] (line string, payload string) string {
		return script.handle(line, payload)
	})
}

fn test_parse_js_ack_reply() {
	s1, c1 := parse_js_ack_reply('\$JS.ACK.ORDERS.C1.1.42.7.1700000000000000000.3')!
	assert s1 == 42 && c1 == 7
	s2, c2 := parse_js_ack_reply('\$JS.ACK.hub.ACC.ORDERS.C1.1.43.8.1700000000000000000.3.tok')!
	assert s2 == 43 && c2 == 8
	parse_js_ack_reply('_INBOX.abc') or { return }
	assert false
}

fn test_ordered_consumer_flow_control_and_gap_reset() {
	fc := 'NATS/1.0 100 FlowControl Request\r\n\r\n'
	mut script := &OrderedScript{
		// cseq 2 is missing: gap
		first:  js_msg('1', 1, 10, 'a') + hmsg_frame('orders', '1', '\$JS.FC.S.xyz', fc) +
			js_msg('1', 3, 12, 'c')
		second: js_msg('3', 1, 11, 'b') + js_msg('3', 2, 12, 'c')
	}
	mut nc, mut mt := ordered_client(mut script)
	defer { nc.close() }
	mut js := nc.jetstream()
	mut oc := js.ordered_consumer('S', OrderedConsumerOptions{})!
	assert oc.name() == 'C1'

	mut got := []string{}
	for _ in 0 .. 3 {
		got << oc.next(time.second)!.text()
	}
	assert got == ['a', 'b', 'c']
	assert oc.resets() == 1
	assert oc.name() == 'C2'

	out := mt.sent()
	assert out.contains('PUB \$JS.FC.S.xyz 0\r\n')
	assert out.contains('"ack_policy":"none"')
	assert out.contains('UNSUB 1\r\n')
	assert out.contains('CONSUMER.DELETE.S.C1')
	assert out.contains('"deliver_policy":"by_start_sequence"')
	assert out.contains('"opt_start_seq":11')
}

fn test_ordered_consumer_heartbeat_detects_gap() {
	hb := 'NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: 2\r\nNats-Last-Stream: 2\r\n\r\n'
	mut script := &OrderedScript{
		first:  js_msg('1', 1, 1, 'a') + hmsg_frame('_INBOX.hb', '1', '', hb)
		second: js_msg('3', 1, 2, 'b')
	}
	mut nc, mut mt := ordered_client(mut script)
	defer { nc.close() }
	mut js := nc.jetstream()
	mut oc := js.ordered_consumer('S', OrderedConsumerOptions{})!
	assert oc.next(time.second)!.text() == 'a'
	// heartbeat says 2 messages were sent but only 1 was received: reset
	assert oc.next(time.second)!.text() == 'b'
	assert oc.resets() == 1
	assert mt.sent().contains('"opt_start_seq":2')
}

fn test_ordered_consumer_timeout() {
	mut script := &OrderedScript{}
	mut nc, _ := ordered_client(mut script)
	defer { nc.close() }
	mut js := nc.jetstream()
	mut oc := js.ordered_consumer('S', OrderedConsumerOptions{})!
	oc.next(20 * time.millisecond) or {
		assert err.msg() == err_timeout
		return
	}
	assert false
}
