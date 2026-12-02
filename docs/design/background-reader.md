# Background reader — design notes

Status: implemented in 0.2.0, except `subscribe_cb()` and `drain()`.

## Problem

The client reads the socket only when the application calls `next_msg()`,
`flush()`, `request()`, `fetch()`, etc. Consequences:

- a publish-only client never answers server `PING`s and gets disconnected;
- async publish ACK callbacks run only when the connection is read;
- a dead connection is never detected while idle;
- the client cannot be used from several threads.

## Decisions

1. Add `sub.next_msg(timeout)` per subscription, keep `nc.next_msg()` working
   (reads a channel shared by all subscriptions).
2. Callbacks (async ACKs, connection events, `subscribe_cb`) run on a
   dedicated dispatch thread, never on the reader thread.
3. Release as 0.2.0 (threads, callbacks called from another thread).

## Spike results (V 0.5.2, NATS 2.14)

| Question | Result |
|---|---|
| `spawn`, `chan`, `select` with timeout | Work as expected. |
| TCP: blocking read in one thread, writes from 4 others | 20,000/20,000 messages, no issue. |
| Closing the socket unblocks a blocked reader | Yes, immediately: `TcpConn.close()` calls `shutdown()` first. |
| TLS: concurrent read and write, no lock | Did not crash in 3 runs, but **unsafe**: mbedTLS and OpenSSL do not support concurrent access to one TLS context (documented in `vlib/net/http/h2_pooled_transport.v`). Not an option. |
| TLS: one I/O lock, one write per message | Correct (20,000/20,000) but **6× slower** (2.7–3.0 s vs 0.45 s): each write waits for the reader's timed read to release the lock. |
| TLS: I/O lock + batched writer (flusher thread) | Correct and **fastest**: 130–330 ms for 20,000 messages, 2 TLS writes. |
| ThreadSanitizer (`-cc gcc -cflags -fsanitize=thread -ldflags -fsanitize=thread`) | Works with V. Found real races in the spike, including `close()` racing with a blocked `read()`. Usable in CI. |

## Design rules derived from the spike

### Transport (TLS and TCP behind one interface)

Follow the `vlib/net/http/h2_pooled_transport.v` pattern:

- One `io_mu` mutex around every TLS context access, plus an `admission`
  mutex taken before `io_mu` so a waiting writer gets the next turn instead of
  the reader re-acquiring the lock forever.
- **Reads:** lock, `conn.read()` with a short timeout (50 ms), unlock. No
  `wait_for_read()` before the read: mbedTLS may hold already decrypted data
  that `select()` on the socket cannot see. Read timeouts are benign wake-ups
  (they also let the reader check for shutdown).
- **Writes:** `wait_for_write()` without the lock, then lock, widen the
  backend timeout (it is shared by reads and writes) for the duration of the
  write, restore 50 ms, unlock.
- Plain TCP may skip `io_mu` (concurrent read/write on a socket fd is safe),
  but keep the same interface.

### Batched writer

- `publish()` appends the protocol bytes to a pending buffer under a cheap
  mutex and wakes the flusher (non-blocking send on a `chan bool{cap: 1}`).
- The flusher thread swaps the buffer and writes it in one call through the
  transport.
- **Bound the pending buffer** (e.g. 8 MB): beyond it, `publish()` blocks or
  returns an error. The spike buffer was unbounded.
- `flush()` = append `PING`, wait for the reader to signal the matching `PONG`
  (FIFO of waiter channels).

### Socket lifetime

Never `close()` the fd while the reader may still call `read()` on it: the
number can be reused by a new socket (reconnect) and the reader would read
someone else's data. Order:

1. `shutdown()` the socket (wakes the reader);
2. wait for the reader thread to exit;
3. `close()` the fd.

Reconnect is driven by the reader thread itself, so no other thread swaps the
socket under it.

## Implementation notes

- Received messages go to bounded `MsgQueue`s rather than V channels: one
  shared queue for `nc.next_msg()`, a private one per internal subscription
  (fetch, ordered consumer, response inbox). A queue can be searched by sid,
  which `sub.next_msg()` needs on the shared queue.
- `request()` waiters and async publish acks are routed by the reader through
  the shared response inbox.
- Lock order: `fmu` (flusher/transport swap) → `mu` (client state) → `wmu`
  (outbound buffer).

## Done

1. Transport + batched writer + reader thread + `PING`/`PONG` + `flush()`.
2. Message queues, `request()` and async ACKs routed by the reader,
   dispatch thread for callbacks.
3. Pinger (stale connection detection), reconnect owned by the reader,
   clean `close()`.
4. `sub.next_msg(timeout)`.
5. JetStream: `fetch()`, ordered consumer and `publish_async_complete()` on
   the reader.
6. CI: ThreadSanitizer, `ping_interval: 1s` server for a publish-only test,
   TLS integration tests.

## Next steps

- `subscribe_cb()`: per-subscription callbacks on the dispatcher.
- `drain()`.
- Review buffering during reconnect: publishes are kept in the outbound
  buffer (up to `max_outbound_bytes`) and sent after the reconnect; a
  separate, smaller limit for that phase may be preferable.
