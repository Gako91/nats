module nats

import time
import net.ssl

// ConnCallback is called when connection state changes (on_reconnect, on_disconnect, on_close).
// Called with mutable access to the Client.
pub type ConnCallback = fn (mut Client)

// ErrorCallback is called when an error occurs.
// Called with mutable access to the Client and an error message.
pub type ErrorCallback = fn (mut Client, string)

// PublishAckCallback is called when an async JetStream publish completes (success or error).
// The result.ack is populated on success, result.error_msg is populated on error.
pub type PublishAckCallback = fn (mut Client, string, PublishResult)

// Options configures a NATS Client connection.
// Use default values with `Options{}` for quick start, or customize fields as needed.
pub struct Options {
pub mut:
	// url: NATS server URL (default: 'nats://localhost:4222')
	url string = default_url
	// servers: list of NATS server URLs for failover
	servers []string
	// name: client name sent to server (for identification)
	name string
	// verbose: request verbose logging from server
	verbose bool
	// pedantic: request pedantic protocol checking from server
	pedantic bool
	// no_echo: if true, subscriptions won't receive messages this client publishes
	no_echo bool
	// headers: if true, enable HMSG protocol support for message headers
	headers bool = true
	// no_responders: if true, server will send 503 responses for un-answered requests
	no_responders bool = true
	// connect_timeout: how long to wait for server connection to establish (default: 2s)
	connect_timeout time.Duration = 2 * time.second
	// Authentication: use ONE of: auth_token, or (user + password)
	// auth_token: bearer token for authentication
	auth_token string
	// user: username for authentication
	user string
	// password: password for authentication
	password string
	// TLS configuration for secure connections
	tls_config ?ssl.SSLConnectConfig
	// allow_reconnect: if true, client will attempt to reconnect after disconnect
	allow_reconnect bool = true
	// max_reconnects: maximum number of reconnect attempts (default: 60)
	max_reconnects int = 60
	// reconnect_time_wait: time to wait between reconnect attempts (default: 2s)
	reconnect_time_wait time.Duration = 2 * time.second
	// publish_async_timeout: timeout for async JetStream publish ACK (default: 5s)
	publish_async_timeout time.Duration = 5 * time.second
	// ping_interval: how often the client sends PING to detect a dead connection (default: 2min)
	ping_interval time.Duration = 2 * time.minute
	// max_pings_out: unanswered PINGs before the connection is considered stale (default: 2)
	max_pings_out int = 2
	// max_pending_msgs: received messages buffered per queue before new ones
	// are dropped as a slow consumer (default: 65536)
	max_pending_msgs int = default_max_pending_msgs
	// max_outbound_bytes: outbound buffer size; publish() fails beyond it,
	// e.g. while reconnecting (default: 64MB)
	max_outbound_bytes int = 64 * 1024 * 1024
	// flush_timeout: how long flush() waits for the server's PONG (default: 10s)
	flush_timeout time.Duration = 10 * time.second
	// Callbacks for connection state changes
	// on_disconnect: called when connection is lost
	on_disconnect ?ConnCallback
	// on_reconnect: called when connection is re-established
	on_reconnect ?ConnCallback
	// on_close: called when connection is closed by user
	on_close ?ConnCallback
	// on_error: called when an error occurs
	on_error ?ErrorCallback
	// on_publish_ack: called when an async JetStream publish receives acknowledgment (optional)
	on_publish_ack ?PublishAckCallback
	// on_publish_error: called when an async JetStream publish fails (optional)
	// Note: Both success and error are handled via on_publish_ack (using result union)
	// This field is kept for future expansion if needed
	on_publish_error ?PublishAckCallback
}
