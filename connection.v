module nats

import json2
import net
import time

// Housekeeping tick: async publish expiry and PING interval checks.
const timer_tick = 100 * time.millisecond

// connect establishes a connection to a NATS server at the given URL.
// Simplest way to connect: `mut nc := connect('nats://localhost:4222')!`
// For more control, use `connect_with_options()` with custom Options.
pub fn connect(url string) !&Client {
	return connect_with_options(Options{
		url: url
	})
}

// connect_with_options establishes a connection with custom Options (auth, TLS, timeouts, etc.).
// Always call close() on the returned Client when done: it stops the
// background threads and releases the socket.
pub fn connect_with_options(opts Options) !&Client {
	mut nc := new_client(opts)
	mut final_opts := opts
	apply_url_credentials(mut final_opts)
	nc.opts = final_opts
	mut r := nc.establish(nc.opts.url, false)!
	nc.mu.lock()
	nc.transport = r.t
	nc.state = .connected
	nc.last_ping = time.now()
	nc.mu.unlock()
	nc.start(mut r)
	return nc
}

fn apply_url_credentials(mut opts Options) {
	url_user, url_pass, url_token := parse_url_credentials(opts.url)
	if url_token != '' {
		opts.auth_token = url_token
	}
	if url_user != '' {
		opts.user = url_user
		opts.password = url_pass
	}
}

// start launches the reader, flusher, timer and dispatch threads.
fn (mut nc Client) start(mut r FrameReader) {
	r.nc = nc
	r.retry = true
	r.t.set_read_timeout(reader_timeout(r.t))
	nc.started = true
	spawn nc.read_loop(r)
	spawn nc.flush_loop()
	spawn nc.timer_loop()
	spawn nc.dispatch_loop()
}

fn reader_timeout(t Transport) time.Duration {
	if t is TlsTransport {
		return tls_reader_timeout
	}
	return tcp_reader_timeout
}

// establish dials `url`, runs the INFO/TLS/CONNECT handshake and waits for the
// server's PONG. With `restore`, the existing subscriptions are sent again
// before the PING. Runs in the caller's thread for the first connection and
// in the reader thread for reconnections; nothing else uses the new socket
// until it is returned.
fn (mut nc Client) establish(url string, restore bool) !FrameReader {
	address := address_from_url(url)!
	hostname := hostname_from_url(url)!
	mut tcp := net.dial_tcp(address)!
	tcp.set_read_timeout(nc.opts.connect_timeout)
	tcp.set_write_timeout(nc.opts.connect_timeout)
	mut r := FrameReader{
		t: new_tcp_transport(tcp)
	}
	nc.handshake(mut r, mut tcp, url, hostname, restore) or {
		r.t.close()
		return err
	}
	return r
}

fn (mut nc Client) handshake(mut r FrameReader, mut tcp net.TcpConn, url string, hostname string, restore bool) ! {
	line := r.read_line()!
	frame := parse_protocol_line(line)
	if frame.op != .info {
		return error('expected INFO from NATS server, got: ${line}')
	}
	info := json2.decode[ServerInfo](frame.payload)!
	nc.mu.lock()
	nc.info = info
	nc.mu.unlock()

	if info.tls_required || nc.opts.tls_config != none || url.starts_with('tls://') {
		mut cfg := nc.opts.tls_config or { ssl_default_config() }
		r.t = new_tls_transport(mut tcp, hostname, cfg, nc.opts.connect_timeout)!
	}

	mut out := 'CONNECT ${json2.encode[ConnectPayload](nc.connect_payload())}${crlf}'
	if restore {
		nc.mu.lock()
		for _, sub in nc.subs {
			out += sub_line(sub)
		}
		nc.mu.unlock()
	}
	out += 'PING${crlf}'
	r.t.write(out.bytes())!

	for {
		l := r.read_line()!
		f := parse_protocol_line(l)
		match f.op {
			.pong {
				return
			}
			.ping {
				r.t.write('PONG${crlf}'.bytes())!
			}
			.err {
				return error('nats: ${f.payload.trim("' ")}')
			}
			.info {
				nc.update_info(f.payload)
			}
			.msg, .hmsg {
				// restored subscriptions can receive messages before the PONG
				nc.read_and_route(mut r, f)!
			}
			.ok, .unknown {}
		}
	}
}

fn (nc &Client) connect_payload() ConnectPayload {
	return ConnectPayload{
		verbose:       nc.opts.verbose
		pedantic:      nc.opts.pedantic
		name:          nc.opts.name
		lang:          client_lang
		version:       client_version
		protocol:      1
		echo:          !nc.opts.no_echo
		headers:       nc.opts.headers
		no_responders: nc.opts.headers && nc.opts.no_responders
		auth_token:    nc.opts.auth_token
		user:          nc.opts.user
		pass:          nc.opts.password
	}
}

fn sub_line(sub Subscription) string {
	if sub.queue == '' {
		return 'SUB ${sub.subject} ${sub.sid}${crlf}'
	}
	return 'SUB ${sub.subject} ${sub.queue} ${sub.sid}${crlf}'
}

fn (mut nc Client) update_info(payload string) {
	info := json2.decode[ServerInfo](payload) or { return }
	nc.mu.lock()
	nc.info = info
	nc.mu.unlock()
}

// ===== Reader thread =====

fn (mut nc Client) read_loop(reader FrameReader) {
	mut r := reader
	for {
		nc.read_frames(mut r) or {
			if nc.is_closing() {
				break
			}
			r = nc.handle_disconnect(err) or { break }
		}
	}
	nc.reader_done <- true
}

// read_frames handles incoming frames until the connection fails or the
// client closes.
fn (mut nc Client) read_frames(mut r FrameReader) ! {
	for {
		line := r.read_line()!
		if line == '' {
			continue
		}
		frame := parse_protocol_line(line)
		match frame.op {
			.msg, .hmsg {
				nc.read_and_route(mut r, frame)!
			}
			.ping {
				nc.send('PONG${crlf}'.bytes()) or {}
			}
			.pong {
				nc.on_pong()
			}
			.ok {}
			.err {
				nc.dispatch_error('nats: server error: ${frame.payload.trim("' ")}')
			}
			.info {
				nc.update_info(frame.payload)
			}
			.unknown {
				return error('nats: unexpected protocol line: ${frame.raw}')
			}
		}
	}
}

fn (mut nc Client) on_pong() {
	nc.mu.lock()
	nc.pings_out = 0
	mut waiter := chan bool{}
	mut has := false
	if nc.pong_waiters.len > 0 {
		waiter = nc.pong_waiters[0]
		nc.pong_waiters.delete(0)
		has = true
	}
	nc.mu.unlock()
	if has {
		select {
			waiter <- true {
			}
			else {
			}
		}
	}
}

// read_and_route reads a MSG/HMSG payload and hands the message to whoever
// waits for it: a request() waiter, an async publish callback, or the queue of
// its subscription. Messages for unknown subscriptions (already
// unsubscribed) and stale replies are dropped.
fn (mut nc Client) read_and_route(mut r FrameReader, frame ProtocolLine) ! {
	msg := if frame.op == .msg { r.read_msg(frame.raw)! } else { r.read_hmsg(frame.raw)! }
	nc.mu.lock()
	if nc.resp_sid != '' && msg.sid == nc.resp_sid {
		if waiter := nc.resp_waiters[msg.subject] {
			nc.mu.unlock()
			select {
				waiter <- msg {
				}
				else {
				}
			}
			return
		}
		if pending := nc.pending_publishes[msg.subject] {
			if !pending.done {
				nc.pending_publishes[msg.subject] = PendingPublish{
					...pending
					done: true
				}
				nc.mu.unlock()
				nc.queue_ack(pending, msg.subject, ack_result(pending.subject, msg))
				return
			}
		}
		nc.mu.unlock()
		return
	}
	sub := nc.subs[msg.sid] or {
		nc.mu.unlock()
		return
	}
	nc.mu.unlock()
	mut q := if sub.q != unsafe { nil } { sub.q } else { nc.msgs }
	if !q.push(msg) {
		nc.dispatch_error('${err_slow_consumer} on ${sub.subject}')
	}
}

// ===== Flusher thread =====

fn (mut nc Client) flush_loop() {
	for {
		select {
			_ := <-nc.wkick {
			}
			timer_tick {
			}
		}
		st := nc.get_state()
		if st == .closing || st == .closed {
			break
		}
		nc.flush_outbound() or {}
	}
	nc.flusher_done <- true
}

// flush_outbound writes the outbound buffer to the socket. Only writes while
// connected (or closing): during a reconnect the buffer is kept and sent once
// the new connection is up.
fn (mut nc Client) flush_outbound() ! {
	nc.fmu.lock()
	defer {
		nc.fmu.unlock()
	}
	nc.mu.lock()
	st := nc.state
	mut t := nc.transport
	nc.mu.unlock()
	if st != .connected && st != .closing {
		return
	}
	nc.wmu.lock()
	buf := nc.wbuf
	nc.wbuf = []u8{}
	nc.wmu.unlock()
	if buf.len == 0 {
		return
	}
	t.write(buf) or {
		// Broken connection: wake the reader, which reconnects.
		t.shutdown()
		return err
	}
}

// send appends protocol bytes to the outbound buffer and wakes the flusher.
fn (mut nc Client) send(data []u8) ! {
	st := nc.get_state()
	if st == .closing || st == .closed {
		return error(err_connection_closed)
	}
	nc.wmu.lock()
	if nc.wbuf.len + data.len > nc.opts.max_outbound_bytes {
		nc.wmu.unlock()
		return error(err_outbound_full)
	}
	nc.wbuf << data
	nc.wmu.unlock()
	nc.kick_flusher()
}

fn (mut nc Client) kick_flusher() {
	select {
		nc.wkick <- true {
		}
		else {
		}
	}
}

// queue_ping appends a PING and registers its PONG waiter atomically, so
// waiters stay in the same order as the PINGs on the wire.
fn (mut nc Client) queue_ping(waiter chan bool) ! {
	nc.mu.lock()
	if nc.state != .connected && nc.state != .reconnecting {
		nc.mu.unlock()
		return error(err_connection_closed)
	}
	nc.wmu.lock()
	nc.pong_waiters << waiter
	nc.wbuf << 'PING${crlf}'.bytes()
	nc.wmu.unlock()
	nc.mu.unlock()
	nc.kick_flusher()
}

// flush waits until the server has processed everything sent before it
// (PING/PONG round trip). Returns an error on timeout (Options.flush_timeout)
// or if the connection is lost meanwhile.
pub fn (mut nc Client) flush() ! {
	waiter := chan bool{cap: 1}
	nc.queue_ping(waiter)!
	select {
		ok := <-waiter {
			if !ok {
				return error(err_connection_closed)
			}
		}
		nc.opts.flush_timeout {
			return error('nats: flush timed out')
		}
	}
}

// ===== Timer thread =====

fn (mut nc Client) timer_loop() {
	for {
		select {
			_ := <-nc.stop_timer {
				break
			}
			timer_tick {
			}
		}
		if nc.is_closing() {
			break
		}
		nc.expire_publishes()
		nc.check_ping()
	}
	nc.timer_done <- true
}

// check_ping sends a PING every ping_interval; after max_pings_out
// unanswered ones the connection is stale and the reader reconnects.
fn (mut nc Client) check_ping() {
	nc.mu.lock()
	if nc.state != .connected || time.since(nc.last_ping) < nc.opts.ping_interval {
		nc.mu.unlock()
		return
	}
	nc.last_ping = time.now()
	stale := nc.pings_out >= nc.opts.max_pings_out
	if !stale {
		nc.pings_out++
	}
	mut t := nc.transport
	nc.mu.unlock()
	if stale {
		nc.dispatch_error('nats: stale connection')
		t.shutdown()
		return
	}
	nc.queue_ping(chan bool{cap: 1}) or {}
}

// ===== Reconnect =====

// handle_disconnect runs in the reader thread when the connection fails.
// It reconnects (if allowed) and returns the reader of the new connection.
fn (mut nc Client) handle_disconnect(cause IError) !FrameReader {
	// Stop the flusher from using the dead transport, then release it.
	nc.fmu.lock()
	nc.mu.lock()
	if nc.state == .closing || nc.state == .closed {
		nc.mu.unlock()
		nc.fmu.unlock()
		return error(err_connection_closed)
	}
	mut old := nc.transport
	nc.transport = NullTransport{}
	nc.state = if nc.opts.allow_reconnect { ConnState.reconnecting } else { ConnState.closed }
	waiters := nc.pong_waiters.clone()
	nc.pong_waiters.clear()
	nc.pings_out = 0
	nc.mu.unlock()
	old.shutdown()
	old.close()
	nc.fmu.unlock()
	for w in waiters {
		select {
			w <- false {
			}
			else {
			}
		}
	}
	nc.dispatch_conn_event(nc.opts.on_disconnect)

	if !nc.opts.allow_reconnect {
		nc.close_queues()
		nc.dispatch_conn_event(nc.opts.on_close)
		return error(err_connection_closed)
	}

	mut urls := []string{}
	urls << nc.opts.servers
	if nc.opts.url !in urls {
		urls << nc.opts.url
	}
	mut attempts := 0
	for attempts < nc.opts.max_reconnects {
		attempts++
		for url in urls {
			if nc.is_closing() {
				return error(err_connection_closed)
			}
			mut r := nc.establish(url, true) or {
				nc.dispatch_error('reconnect attempt failed for ${url}: ${err}')
				continue
			}
			r.nc = nc
			r.retry = true
			r.t.set_read_timeout(reader_timeout(r.t))
			nc.fmu.lock()
			nc.mu.lock()
			if nc.state != .reconnecting {
				nc.mu.unlock()
				nc.fmu.unlock()
				r.t.close()
				return error(err_connection_closed)
			}
			nc.transport = r.t
			nc.state = .connected
			nc.last_ping = time.now()
			nc.mu.unlock()
			nc.fmu.unlock()
			nc.kick_flusher()
			nc.dispatch_conn_event(nc.opts.on_reconnect)
			return r
		}
		nc.sleep_unless_closing(nc.opts.reconnect_time_wait)
	}

	nc.mu.lock()
	nc.state = .closed
	nc.mu.unlock()
	nc.close_queues()
	nc.dispatch_error('nats: reconnect failed after ${attempts} attempts (${cause})')
	nc.dispatch_conn_event(nc.opts.on_close)
	return error(err_connection_closed)
}

fn (mut nc Client) sleep_unless_closing(d time.Duration) {
	deadline := time.now().add(d)
	for time.now() < deadline && !nc.is_closing() {
		time.sleep(10 * time.millisecond)
	}
}

// close_queues wakes everyone waiting for a message: no more will come.
fn (mut nc Client) close_queues() {
	nc.mu.lock()
	subs := nc.subs.values()
	nc.mu.unlock()
	nc.msgs.close()
	for sub in subs {
		if sub.q != unsafe { nil } {
			mut q := sub.q
			q.close()
		}
	}
}

// disconnect_for_testing simulates a network failure: the reader sees the
// connection drop and reconnects (if allowed).
pub fn (mut nc Client) disconnect_for_testing() ! {
	nc.mu.lock()
	mut t := nc.transport
	nc.mu.unlock()
	t.shutdown()
}

// ===== Close =====

// close sends what is still buffered, stops the background threads, closes
// the socket and calls on_close. Messages already received can still be read
// with next_msg(); new calls return err_connection_closed.
pub fn (mut nc Client) close() {
	nc.mu.lock()
	if nc.state == .closing || nc.state == .closed {
		nc.mu.unlock()
		return
	}
	was_connected := nc.state == .connected
	nc.state = .closing
	mut t := nc.transport
	nc.mu.unlock()

	if was_connected {
		nc.flush_outbound() or {}
	}
	if nc.started {
		select {
			nc.stop_timer <- true {
			}
			else {
			}
		}
		nc.kick_flusher()
		t.shutdown()
		wait_done(nc.reader_done, nc.opts.connect_timeout + time.second)
		wait_done(nc.flusher_done, time.second)
		wait_done(nc.timer_done, time.second)
	}
	t.close()

	nc.mu.lock()
	nc.state = .closed
	nc.transport = NullTransport{}
	waiters := nc.pong_waiters.clone()
	nc.pong_waiters.clear()
	nc.mu.unlock()
	for w in waiters {
		select {
			w <- false {
			}
			else {
			}
		}
	}
	nc.close_queues()

	if nc.started {
		// Let queued callbacks run, then stop the dispatch thread. It is not
		// joined: close() may be called from a callback.
		nc.wait_dispatcher_idle(time.second)
		nc.dispatcher.push(Job{
			kind: .stop
		})
	}
	if cb := nc.opts.on_close {
		cb(mut nc)
	}
}

fn wait_done(done chan bool, timeout time.Duration) {
	select {
		_ := <-done {
		}
		timeout {
		}
	}
}
