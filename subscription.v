module nats

// Subscription represents an active subscription to a NATS subject.
// Read its messages with `sub.next_msg(timeout)` (or `nc.next_msg()` for all
// subscriptions), and stop it with `nc.unsubscribe(sub)`.
pub struct Subscription {
pub:
	subject string
	queue   string
	sid     string
mut:
	nc &Client   = unsafe { nil }
	q  &MsgQueue = unsafe { nil } // own queue (private subscription), nil = client queue
}
