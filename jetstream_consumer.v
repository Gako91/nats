module nats

import json2
import time

// DeliverPolicy controls where message delivery starts for a consumer.
pub enum DeliverPolicy {
	// all: deliver all available messages from the beginning of the stream
	all
	// last: deliver only the last message per subject
	last
	// new: deliver only new messages arriving after the consumer is created
	new
	// by_start_sequence: deliver from a specific sequence number (set deliver_start_sequence)
	by_start_sequence
	// by_start_time: deliver from a specific point in time (set deliver_start_time)
	by_start_time
	// last_per_subject: deliver the last message per subject
	last_per_subject
}

// AckPolicy controls how acknowledgments are handled for a consumer.
pub enum AckPolicy {
	// none: no acknowledgment required — messages are auto-acked
	none
	// all: acknowledging message N acks all messages up to N
	all
	// explicit: each message must be individually acknowledged
	explicit
}

// ReplayPolicy controls message replay speed when delivering old messages.
pub enum ReplayPolicy {
	// instant: deliver all messages as fast as possible
	instant
	// original: replay messages at the original rate they were published
	original
}

// ConsumerConfig describes the configuration for a JetStream consumer.
// Durable consumers persist across restarts (set durable_name).
// Ephemeral consumers are auto-deleted when inactive (leave durable_name empty).
pub struct ConsumerConfig {
pub mut:
	// durable_name: persistent name for durable consumers. Empty = ephemeral.
	durable_name string @[json: 'durable_name'; omitempty]
	// description: optional human-readable description
	description string @[json: 'description'; omitempty]
	// deliver_policy: where to start delivering messages from (default: all)
	deliver_policy DeliverPolicy @[json: 'deliver_policy']
	// deliver_start_sequence: starting sequence when deliver_policy = by_start_sequence
	deliver_start_sequence u64 @[json: 'opt_start_seq'; omitempty]
	// deliver_start_time: RFC 3339 timestamp when deliver_policy = by_start_time
	deliver_start_time string @[json: 'opt_start_time'; omitempty]
	// ack_policy: how messages should be acknowledged (default: explicit)
	ack_policy AckPolicy @[json: 'ack_policy']
	// ack_wait: nanoseconds before an unacknowledged message is redelivered (default: 30s)
	ack_wait i64 @[json: 'ack_wait'; omitempty]
	// max_deliver: maximum number of delivery attempts (-1 = unlimited)
	max_deliver int @[json: 'max_deliver'; omitempty]
	// filter_subject: optional subject filter, must be a subset of the stream's subjects
	filter_subject string @[json: 'filter_subject'; omitempty]
	// replay_policy: instant or original speed replay (default: instant)
	replay_policy ReplayPolicy @[json: 'replay_policy']
	// max_waiting: maximum number of pending pull requests (pull consumers only)
	max_waiting int @[json: 'max_waiting'; omitempty]
	// max_ack_pending: maximum number of unacknowledged messages in flight
	max_ack_pending int @[json: 'max_ack_pending'; omitempty]
	// flow_control: enable flow control for push consumers
	flow_control bool @[json: 'flow_control'; omitempty]
	// idle_heartbeat: nanoseconds between heartbeats for push consumers (0 = disabled)
	idle_heartbeat i64 @[json: 'idle_heartbeat'; omitempty]
	// deliver_subject: push subject for push-based consumers (empty = pull consumer)
	deliver_subject string @[json: 'deliver_subject'; omitempty]
	// deliver_group: queue group name for push consumers with load balancing
	deliver_group string @[json: 'deliver_group'; omitempty]
	// headers_only: deliver only message headers, no body
	headers_only bool @[json: 'headers_only'; omitempty]
	// mem_storage: store consumer state in memory instead of file
	mem_storage bool @[json: 'mem_storage'; omitempty]
	// num_replicas: consumer replicas (0 = inherit from stream)
	num_replicas int @[json: 'num_replicas'; omitempty]
}

// SequenceInfo holds paired stream and consumer sequence numbers.
pub struct SequenceInfo {
pub:
	// consumer_seq: sequence number within the consumer's delivery order
	consumer_seq u64 @[json: 'consumer_seq']
	// stream_seq: sequence number within the stream
	stream_seq u64 @[json: 'stream_seq']
}

// ConsumerInfo contains the current state and configuration of a consumer.
pub struct ConsumerInfo {
pub:
	// stream_name: the stream this consumer belongs to
	stream_name string @[json: 'stream_name']
	// name: the consumer's name (same as durable_name for durable consumers)
	name string
	// created: ISO 8601 timestamp when consumer was created
	created string
	// config: the consumer's current configuration
	config ConsumerConfig
	// delivered: last successfully delivered message sequence
	delivered SequenceInfo
	// ack_floor: highest contiguous acknowledged sequence
	ack_floor SequenceInfo @[json: 'ack_floor']
	// num_pending: number of messages waiting to be delivered
	num_pending u64 @[json: 'num_pending']
	// num_redelivered: number of messages that have been redelivered
	num_redelivered u64 @[json: 'num_redelivered']
	// num_waiting: number of pending pull requests (pull consumers only)
	num_waiting int @[json: 'num_waiting']
	// num_ack_pending: number of messages delivered but not yet acknowledged
	num_ack_pending int @[json: 'num_ack_pending']
}

struct CreateConsumerRequest {
pub mut:
	stream_name string         @[json: 'stream_name']
	config      ConsumerConfig @[json: 'config']
}

// add_consumer creates a new consumer on the given stream.
// For durable consumers, set cfg.durable_name. For ephemeral, leave it empty.
// Returns the ConsumerInfo with the server-assigned name and initial state.
pub fn (mut js JetStream) add_consumer(stream_name string, cfg ConsumerConfig) !ConsumerInfo {
	if stream_name == '' {
		return error('stream name must not be empty')
	}
	subject := if cfg.durable_name != '' {
		'${js.prefix}.CONSUMER.DURABLE.CREATE.${stream_name}.${cfg.durable_name}'
	} else {
		'${js.prefix}.CONSUMER.CREATE.${stream_name}'
	}
	req := CreateConsumerRequest{
		stream_name: stream_name
		config:      cfg
	}
	msg := js.api_request(subject, json2.encode[CreateConsumerRequest](req).bytes(), 5 * time.second)!
	return json2.decode[ConsumerInfo](msg.text())!
}

// update_consumer updates an existing durable consumer's configuration.
// Only mutable fields (ack_wait, max_deliver, etc.) can be changed after creation.
// Returns error if the consumer doesn't exist or durable_name is empty.
pub fn (mut js JetStream) update_consumer(stream_name string, cfg ConsumerConfig) !ConsumerInfo {
	if stream_name == '' {
		return error('stream name must not be empty')
	}
	if cfg.durable_name == '' {
		return error('consumer durable_name must not be empty for update')
	}
	req := CreateConsumerRequest{
		stream_name: stream_name
		config:      cfg
	}
	msg := js.api_request('${js.prefix}.CONSUMER.DURABLE.CREATE.${stream_name}.${cfg.durable_name}',
		json2.encode[CreateConsumerRequest](req).bytes(), 5 * time.second)!
	return json2.decode[ConsumerInfo](msg.text())!
}

// consumer_info retrieves the current state and configuration of a consumer.
// Returns error if the stream or consumer doesn't exist.
pub fn (mut js JetStream) consumer_info(stream_name string, consumer_name string) !ConsumerInfo {
	if stream_name == '' {
		return error('stream name must not be empty')
	}
	if consumer_name == '' {
		return error('consumer name must not be empty')
	}
	msg := js.api_request('${js.prefix}.CONSUMER.INFO.${stream_name}.${consumer_name}', []u8{},
		5 * time.second)!
	return json2.decode[ConsumerInfo](msg.text())!
}

// delete_consumer permanently removes a consumer from a stream.
// For durable consumers this also deletes their stored state.
// Returns error if the stream or consumer doesn't exist.
pub fn (mut js JetStream) delete_consumer(stream_name string, consumer_name string) !bool {
	if stream_name == '' {
		return error('stream name must not be empty')
	}
	if consumer_name == '' {
		return error('consumer name must not be empty')
	}
	msg := js.api_request('${js.prefix}.CONSUMER.DELETE.${stream_name}.${consumer_name}', []u8{},
		5 * time.second)!
	resp := json2.decode[ApiSuccessResponse](msg.text())!
	return resp.success
}

// ===== Pull Consumer Support =====

// PullConsumerOptions configures settings for pull consumer creation.
pub struct PullConsumerOptions {
pub:
	// durable_name: name for a durable consumer (empty = ephemeral)
	durable_name string
	// max_waiting: max concurrent pull requests (default: 512)
	max_waiting int = 512
	// max_ack_pending: max messages in flight before ack (default: 1000)
	max_ack_pending int = 1000
	// filter_subject: optional subject filter within the stream
	filter_subject string
}

// pull_consumer_create creates a pull-based consumer on a stream.
// Pull consumers require explicit requests to fetch messages (no push delivery).
// Returns ConsumerInfo with the consumer's server-assigned name and state.
pub fn (mut js JetStream) pull_consumer_create(stream_name string, opts PullConsumerOptions) !ConsumerInfo {
	if stream_name == '' {
		return error('stream name must not be empty')
	}

	mut cfg := ConsumerConfig{
		durable_name:    opts.durable_name
		ack_policy:      .explicit
		deliver_policy:  .all
		max_waiting:     opts.max_waiting
		max_ack_pending: opts.max_ack_pending
		filter_subject:  opts.filter_subject
		// For pull consumers, deliver_subject must be empty
		deliver_subject: ''
	}

	return js.add_consumer(stream_name, cfg)
}

// PullFetchOptions configures a single fetch() request for a pull consumer.
pub struct PullFetchOptions {
pub:
	// batch: number of messages to request
	batch int = 10
	// max_bytes: max bytes to receive (0 = unlimited)
	max_bytes int
	// idle_timeout_ms: how long the pull request stays open on the server
	// (sent as `expires`); fetch() returns after this time with what it has
	idle_timeout_ms i64 = 5000
}

// extra time to wait for the server's 408 after the pull request expires
const fetch_expiry_margin = 500 * time.millisecond

// pull_request_json builds the JSON body of a $JS.API.CONSUMER.MSG.NEXT request.
fn pull_request_json(opts PullFetchOptions) string {
	mut body := '{"batch":${opts.batch}'
	if opts.idle_timeout_ms > 0 {
		body += ',"expires":${opts.idle_timeout_ms * 1_000_000}'
	}
	if opts.max_bytes > 0 {
		body += ',"max_bytes":${opts.max_bytes}'
	}
	return body + '}'
}

// fetch retrieves up to opts.batch messages from a pull consumer.
// Returns when the batch is full, the server reports no more messages for
// this request (404/408), or opts.idle_timeout_ms elapses.
// Server errors (e.g. 409 consumer deleted) are returned in the error list,
// with the messages received before them.
pub fn (mut js JetStream) fetch(stream_name string, consumer_name string, opts PullFetchOptions) !([]Msg, []IError) {
	if stream_name == '' {
		return error('stream name must not be empty')
	}
	if consumer_name == '' {
		return error('consumer name must not be empty')
	}
	if opts.batch <= 0 {
		return error('batch must be > 0')
	}

	subject := '${js.prefix}.CONSUMER.MSG.NEXT.${stream_name}.${consumer_name}'

	// A dedicated inbox per fetch: the server can still deliver to it after
	// we return, and those late messages must not reach another request.
	// No flush needed: the server processes SUB before the following PUB.
	inbox := new_inbox()
	sub := js.nc.subscribe(inbox)!
	defer { js.nc.unsubscribe(sub) or {} }
	js.nc.publish_with_reply(subject, inbox, pull_request_json(opts).bytes())!

	mut messages := []Msg{}
	mut errors := []IError{}
	timeout := if opts.idle_timeout_ms > 0 {
		opts.idle_timeout_ms * time.millisecond + fetch_expiry_margin
	} else {
		js.nc.opts.connect_timeout
	}
	deadline := time.now().add(timeout)
	defer {
		js.nc.set_read_timeout(js.nc.opts.connect_timeout)
	}

	for messages.len < opts.batch {
		remaining := deadline - time.now()
		if remaining <= 0 {
			break
		}
		js.nc.set_read_timeout(remaining)

		// Only messages for this pull request; others are kept for next_msg().
		msg := js.nc.next_msg_for_sid(sub.sid) or {
			if !is_timeout_error(err) {
				errors << err
			}
			break
		}

		match msg.status {
			0 {
				messages << msg
			}
			100 {
				// idle heartbeat
				continue
			}
			404, 408 {
				// 404 No Messages / 408 Request Timeout: normal end of this request
				break
			}
			409 {
				// MaxBytes reached ends the batch normally; other 409s are errors
				if !msg.description.contains('MaxBytes') {
					errors << error('nats: pull request failed: 409 ${msg.description}')
				}
				break
			}
			else {
				errors << error('nats: pull request failed: ${msg.status} ${msg.description}')
				break
			}
		}
	}

	return messages, errors
}

// ===== Ordered Consumer Support =====

// OrderedConsumerOptions configures an ordered consumer.
pub struct OrderedConsumerOptions {
pub:
	// deliver_policy: where to start (default: all for replay, new for real-time)
	deliver_policy DeliverPolicy = .all
	// max_ack_pending: ignored, ordered consumers do not use acks (kept for compatibility)
	max_ack_pending int = 1000
	// filter_subject: optional subject filter (default: all subjects)
	filter_subject string
	// flow_control_ms: idle heartbeat interval used to detect stalls (default: 5s)
	flow_control_ms i64 = 5000
}

// OrderedConsumer delivers a stream's messages strictly in order, without gaps
// or duplicates. It is an ephemeral push consumer (no acks, in memory) that is
// transparently recreated from the last received stream sequence whenever a
// gap is detected (missed message, lost heartbeat, deleted consumer).
// Create it with JetStream.ordered_consumer() and read with next().
@[heap]
pub struct OrderedConsumer {
mut:
	js            JetStream
	stream        string
	opts          OrderedConsumerOptions
	sub           Subscription
	consumer_name string
	expected_cseq u64 = 1
	last_sseq     u64
	resets        int
	closed        bool
}

// ordered_consumer creates an ordered consumer on `stream_name`.
pub fn (mut js JetStream) ordered_consumer(stream_name string, opts OrderedConsumerOptions) !&OrderedConsumer {
	if stream_name == '' {
		return error('stream name must not be empty')
	}
	mut oc := &OrderedConsumer{
		js:     js
		stream: stream_name
		opts:   opts
	}
	oc.create()!
	return oc
}

// name returns the server name of the current underlying consumer
// (it changes after a reset).
pub fn (oc &OrderedConsumer) name() string {
	return oc.consumer_name
}

// resets returns how many times the consumer was recreated after a gap.
pub fn (oc &OrderedConsumer) resets() int {
	return oc.resets
}

// next returns the next message of the stream, in order. Flow control and
// heartbeats are handled internally. Returns err_timeout if no message arrives
// within `timeout`. Messages for other subscriptions are kept for next_msg().
pub fn (mut oc OrderedConsumer) next(timeout time.Duration) !Msg {
	if oc.closed {
		return error('nats: ordered consumer is closed')
	}
	mut nc := oc.js.nc
	deadline := time.now().add(timeout)
	defer {
		nc.set_read_timeout(nc.opts.connect_timeout)
	}
	for {
		remaining := deadline - time.now()
		if remaining <= 0 {
			return error(err_timeout)
		}
		nc.set_read_timeout(remaining)
		msg := nc.next_msg_for_sid(oc.sub.sid) or {
			if is_timeout_error(err) {
				return error(err_timeout)
			}
			return err
		}

		if msg.status == 100 {
			// Flow control request: the server waits for an empty reply
			if msg.reply != '' {
				nc.publish(msg.reply, []u8{})!
			}
			if stalled := msg.headers['Nats-Consumer-Stalled'] {
				nc.publish(stalled, []u8{})!
			}
			// Idle heartbeat carries the last consumer sequence sent
			if last := msg.headers['Nats-Last-Consumer'] {
				if last.u64() != oc.expected_cseq - 1 {
					oc.reset()!
				}
			}
			continue
		}
		if msg.status != 0 {
			// e.g. 409 Consumer Deleted: recreate from where we are
			oc.reset()!
			continue
		}

		sseq, cseq := parse_js_ack_reply(msg.reply)!
		if cseq != oc.expected_cseq {
			oc.reset()!
			continue
		}
		oc.expected_cseq++
		oc.last_sseq = sseq
		return msg
	}
	return error(err_timeout)
}

// close stops the subscription and deletes the server-side consumer.
pub fn (mut oc OrderedConsumer) close() {
	if oc.closed {
		return
	}
	oc.closed = true
	oc.destroy()
}

fn (mut oc OrderedConsumer) create() ! {
	mut nc := oc.js.nc
	// Subscribe before creating the consumer so no message is missed.
	sub := nc.subscribe(new_inbox())!
	mut cfg := ConsumerConfig{
		deliver_subject: sub.subject
		deliver_policy:  oc.opts.deliver_policy
		ack_policy:      .none
		max_deliver:     1
		filter_subject:  oc.opts.filter_subject
		flow_control:    true
		idle_heartbeat:  oc.opts.flow_control_ms * 1_000_000
		mem_storage:     true
		num_replicas:    1
	}
	if oc.last_sseq > 0 {
		cfg.deliver_policy = .by_start_sequence
		cfg.deliver_start_sequence = oc.last_sseq + 1
	}
	info := oc.js.add_consumer(oc.stream, cfg) or {
		nc.unsubscribe(sub) or {}
		return err
	}
	oc.sub = sub
	oc.consumer_name = info.name
	oc.expected_cseq = 1
}

fn (mut oc OrderedConsumer) destroy() {
	mut nc := oc.js.nc
	nc.unsubscribe(oc.sub) or {}
	if oc.consumer_name != '' {
		oc.js.delete_consumer(oc.stream, oc.consumer_name) or {}
		oc.consumer_name = ''
	}
}

fn (mut oc OrderedConsumer) reset() ! {
	oc.resets++
	oc.destroy()
	oc.create()!
}

// parse_js_ack_reply extracts (stream_seq, consumer_seq) from a JetStream
// message reply subject. Supports both formats:
//   v1: $JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<ts>.<pending>
//   v2: $JS.ACK.<domain>.<account>.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<ts>.<pending>[.<token>]
fn parse_js_ack_reply(reply string) !(u64, u64) {
	tokens := reply.split('.')
	if tokens.len < 9 || tokens[0] != '\$JS' || tokens[1] != 'ACK' {
		return error('nats: not a JetStream message reply: ${reply}')
	}
	offset := if tokens.len == 9 { 2 } else { 4 }
	if tokens.len < offset + 7 {
		return error('nats: invalid JetStream reply: ${reply}')
	}
	return tokens[offset + 3].u64(), tokens[offset + 4].u64()
}

// ordered_consumer_create creates an ephemeral push consumer.
// Deprecated: it does not detect gaps nor answer flow control, and messages
// sent before subscribe_to_ordered_consumer() may be lost.
@[deprecated: 'use js.ordered_consumer() and OrderedConsumer.next() instead']
pub fn (mut js JetStream) ordered_consumer_create(stream_name string, opts OrderedConsumerOptions) !ConsumerInfo {
	if stream_name == '' {
		return error('stream name must not be empty')
	}
	cfg := ConsumerConfig{
		deliver_subject: new_inbox()
		ack_policy:      .none
		max_deliver:     1
		deliver_policy:  opts.deliver_policy
		filter_subject:  opts.filter_subject
		mem_storage:     true
	}
	return js.add_consumer(stream_name, cfg)
}

// subscribe_to_ordered_consumer subscribes to a consumer's delivery subject.
@[deprecated: 'use js.ordered_consumer() and OrderedConsumer.next() instead']
pub fn (mut js JetStream) subscribe_to_ordered_consumer(deliver_subject string) !Subscription {
	if deliver_subject == '' {
		return error('deliver_subject must not be empty')
	}
	return js.nc.subscribe(deliver_subject)
}
