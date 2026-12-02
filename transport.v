module nats

import net
import net.ssl
import sync
import time

// Read timeout used by the background reader. Timeouts are benign wake-ups
// (the reader retries); they bound how long a TLS read holds the I/O lock and
// how fast the reader notices close().
const tcp_reader_timeout = time.second
const tls_reader_timeout = 50 * time.millisecond
// Budget for one TLS write, and poll interval while waiting for the socket to
// become writable (see TlsTransport.write).
const tls_write_limit = 30 * time.second
const tls_write_poll = 500 * time.millisecond

// Transport is one connection to a server. The background reader is the only
// caller of read(); the flusher is the only caller of write() once the
// connection is established. shutdown() may be called from any thread: it
// wakes a blocked read() without releasing the file descriptor. close()
// releases the descriptor and must only be called once no thread can still
// use the transport (see Client.handle_disconnect and Client.close).
interface Transport {
mut:
	read(mut buf []u8) !int
	write(data []u8) !
	set_read_timeout(d time.Duration)
	shutdown()
	close()
}

fn ssl_default_config() ssl.SSLConnectConfig {
	return ssl.SSLConnectConfig{}
}

// NullTransport is the transport of a client that is not connected.
struct NullTransport {}

fn (mut t NullTransport) read(mut _ []u8) !int {
	return error(err_connection_closed)
}

fn (mut t NullTransport) write(_ []u8) ! {
	return error(err_connection_closed)
}

fn (mut t NullTransport) set_read_timeout(_ time.Duration) {}

fn (mut t NullTransport) shutdown() {}

fn (mut t NullTransport) close() {}

// TcpTransport: concurrent read and write on one TCP socket are safe, so no
// I/O lock is needed.
@[heap]
struct TcpTransport {
mut:
	conn   &net.TcpConn
	mu     sync.Mutex
	closed bool
}

fn new_tcp_transport(conn &net.TcpConn) &TcpTransport {
	mut t := &TcpTransport{
		conn: conn
	}
	t.mu.init()
	return t
}

fn (mut t TcpTransport) read(mut buf []u8) !int {
	return t.conn.read(mut buf)
}

fn (mut t TcpTransport) write(data []u8) ! {
	t.conn.write(data)!
}

fn (mut t TcpTransport) set_read_timeout(d time.Duration) {
	t.conn.set_read_timeout(d)
}

fn (mut t TcpTransport) shutdown() {
	t.mu.lock()
	if !t.closed {
		net.shutdown(t.conn.sock.handle)
	}
	t.mu.unlock()
}

fn (mut t TcpTransport) close() {
	t.mu.lock()
	if !t.closed {
		t.closed = true
		t.conn.close() or {}
	}
	t.mu.unlock()
}

// TlsTransport shares one TLS session between the reader and the flusher.
// mbedTLS and OpenSSL do not support concurrent use of one TLS context, so
// every access holds io_mu. The pattern follows vlib/net/http/h2_pooled_transport.v:
// - admission: a waiting writer takes the next turn instead of the reader
//   re-acquiring io_mu forever;
// - reads hold io_mu with a short timeout and no readiness poll first (the
//   TLS library may already hold decrypted data the socket does not show);
// - writes wait for writability without the lock, then widen the backend
//   timeout (shared by reads and writes) for the span of the write.
@[heap]
struct TlsTransport {
mut:
	conn         &ssl.SSLConn
	io_mu        sync.Mutex
	admission    sync.Mutex
	closed       bool
	read_timeout time.Duration
}

fn new_tls_transport(mut tcp net.TcpConn, hostname string, cfg ssl.SSLConnectConfig, timeout time.Duration) !&TlsTransport {
	mut conn := ssl.new_ssl_conn(cfg)!
	conn.connect(mut tcp, hostname)!
	conn.set_read_timeout(timeout)
	mut t := &TlsTransport{
		conn:         conn
		read_timeout: timeout
	}
	t.io_mu.init()
	t.admission.init()
	return t
}

fn (mut t TlsTransport) lock_io() {
	t.admission.lock()
	t.io_mu.lock()
	t.admission.unlock()
}

fn (mut t TlsTransport) read(mut buf []u8) !int {
	t.lock_io()
	if t.closed {
		t.io_mu.unlock()
		return error(err_connection_closed)
	}
	n := t.conn.read(mut buf) or {
		t.io_mu.unlock()
		return err
	}
	t.io_mu.unlock()
	return n
}

fn (mut t TlsTransport) write(data []u8) ! {
	deadline := time.now().add(tls_write_limit)
	for {
		t.conn.wait_for_write(tls_write_poll) or {
			if is_timeout_error(err) && time.now() < deadline {
				continue
			}
			return err
		}
		break
	}
	t.lock_io()
	if t.closed {
		t.io_mu.unlock()
		return error(err_connection_closed)
	}
	t.conn.set_read_timeout(tls_write_limit)
	t.conn.write(data) or {
		t.conn.set_read_timeout(t.read_timeout)
		t.io_mu.unlock()
		return err
	}
	t.conn.set_read_timeout(t.read_timeout)
	t.io_mu.unlock()
}

fn (mut t TlsTransport) set_read_timeout(d time.Duration) {
	t.lock_io()
	t.read_timeout = d
	t.conn.set_read_timeout(d)
	t.io_mu.unlock()
}

// shutdown only touches the socket, never the TLS context: no lock needed.
fn (mut t TlsTransport) shutdown() {
	net.shutdown(t.conn.handle)
}

fn (mut t TlsTransport) close() {
	t.lock_io()
	if !t.closed {
		t.closed = true
		t.conn.shutdown() or {}
	}
	t.io_mu.unlock()
}

// FrameReader reads NATS protocol lines and payloads from a transport.
// In reader mode (`retry` true), read timeouts are retried until the client
// starts closing; during the handshake they are returned as errors.
struct FrameReader {
mut:
	t     Transport
	buf   []u8 = []u8{len: 32768}
	off   int
	len   int
	nc    &Client = unsafe { nil }
	retry bool
}

fn (mut r FrameReader) fill() ! {
	for {
		n := r.t.read(mut r.buf) or {
			if r.retry && is_timeout_error(err) {
				if r.nc != unsafe { nil } && r.nc.is_closing() {
					return error(err_connection_closed)
				}
				continue
			}
			return err
		}
		if n <= 0 {
			return error(err_connection_closed)
		}
		r.off = 0
		r.len = n
		return
	}
}

fn (mut r FrameReader) read_line() !string {
	mut line := []u8{}
	for {
		if r.off >= r.len {
			r.fill()!
		}
		mut found := -1
		for i in r.off .. r.len {
			if r.buf[i] == `\n` {
				found = i
				break
			}
		}
		if found == -1 {
			line << r.buf[r.off..r.len]
			r.off = r.len
			continue
		}
		line << r.buf[r.off..found]
		r.off = found + 1
		if line.len > 0 && line[line.len - 1] == `\r` {
			line.delete_last()
		}
		return line.bytestr()
	}
	return error(err_connection_closed)
}

fn (mut r FrameReader) read_exact(size int) ![]u8 {
	mut data := []u8{len: size}
	mut got := 0
	for got < size {
		if r.off >= r.len {
			r.fill()!
		}
		available := r.len - r.off
		want := size - got
		n := if available < want { available } else { want }
		copy(mut data[got..got + n], r.buf[r.off..r.off + n])
		r.off += n
		got += n
	}
	return data
}

fn (mut r FrameReader) read_msg_terminator() ! {
	terminator := r.read_exact(2)!
	if terminator.bytestr() != crlf {
		return error('invalid message terminator')
	}
}

// read_msg reads the payload of a MSG frame whose protocol line is `line`.
fn (mut r FrameReader) read_msg(line string) !Msg {
	parts := line.split(' ')
	if parts.len != 4 && parts.len != 5 {
		return error('nats: invalid protocol line: ${line}')
	}
	mut reply := ''
	mut size_txt := parts[3]
	if parts.len == 5 {
		reply = parts[3]
		size_txt = parts[4]
	}
	size := size_txt.int()
	if size < 0 || (size == 0 && size_txt != '0') {
		return error('invalid MSG payload size: ${size_txt}')
	}
	data := r.read_exact(size)!
	r.read_msg_terminator()!
	return Msg{
		subject: parts[1]
		sid:     parts[2]
		reply:   reply
		data:    data
	}
}

// read_hmsg reads the headers and payload of an HMSG frame.
fn (mut r FrameReader) read_hmsg(line string) !Msg {
	parts := line.split(' ')
	if parts.len != 5 && parts.len != 6 {
		return error('nats: invalid protocol line: ${line}')
	}
	mut reply := ''
	mut header_size_txt := parts[3]
	mut total_size_txt := parts[4]
	if parts.len == 6 {
		reply = parts[3]
		header_size_txt = parts[4]
		total_size_txt = parts[5]
	}
	header_size := header_size_txt.int()
	total_size := total_size_txt.int()
	if header_size < 0 || total_size < 0 || header_size > total_size {
		return error('invalid HMSG sizes: ${line}')
	}
	wire_data := r.read_exact(total_size)!
	r.read_msg_terminator()!
	parsed := parse_header_block(wire_data[..header_size].bytestr())
	return Msg{
		subject:     parts[1]
		sid:         parts[2]
		reply:       reply
		data:        wire_data[header_size..].clone()
		headers:     parsed.headers
		status:      parsed.status
		description: parsed.description
	}
}
