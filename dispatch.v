module nats

import sync
import time

enum JobKind {
	conn_event
	error_event
	publish_ack
	stop
}

// Job is one callback to run on the dispatch thread.
struct Job {
	kind    JobKind
	conn_cb ?ConnCallback
	err_cb  ?ErrorCallback
	message string
	ack_cb  ?PublishAckCallback
	subject string
	result  PublishResult
	reply   string // async publish entry to remove once its callback ran
}

// Dispatcher runs user callbacks, in order, on one dedicated thread, so a
// slow callback never blocks the reader.
@[heap]
struct Dispatcher {
mut:
	mu     sync.Mutex
	jobs   []Job
	notify chan bool
}

fn new_dispatcher() &Dispatcher {
	mut d := &Dispatcher{
		notify: chan bool{cap: 1}
	}
	d.mu.init()
	return d
}

fn (mut d Dispatcher) push(job Job) {
	d.mu.lock()
	d.jobs << job
	d.mu.unlock()
	select {
		d.notify <- true {
		}
		else {
		}
	}
}

fn (mut d Dispatcher) take() []Job {
	d.mu.lock()
	jobs := d.jobs.clone()
	d.jobs.clear()
	d.mu.unlock()
	return jobs
}

fn (mut nc Client) dispatch_loop() {
	for {
		select {
			_ := <-nc.dispatcher.notify {
			}
			queue_poll {
			}
		}
		for job in nc.dispatcher.take() {
			match job.kind {
				.stop {
					return
				}
				.conn_event {
					if cb := job.conn_cb {
						cb(mut nc)
					}
				}
				.error_event {
					if cb := job.err_cb {
						cb(mut nc, job.message)
					}
				}
				.publish_ack {
					if cb := job.ack_cb {
						cb(mut nc, job.subject, job.result)
					}
					nc.mu.lock()
					nc.pending_publishes.delete(job.reply)
					nc.mu.unlock()
					select {
						nc.acks_changed <- true {
						}
						else {
						}
					}
				}
			}
		}
	}
}

fn (mut nc Client) dispatch_conn_event(cb ?ConnCallback) {
	if cb != none {
		nc.dispatcher.push(Job{
			kind:    .conn_event
			conn_cb: cb
		})
	}
}

fn (mut nc Client) dispatch_error(message string) {
	if cb := nc.opts.on_error {
		nc.dispatcher.push(Job{
			kind:    .error_event
			err_cb:  cb
			message: message
		})
	}
}

// wait_dispatcher_idle waits until every queued job has run, so callbacks
// queued before close() still run before close() returns.
fn (mut nc Client) wait_dispatcher_idle(timeout time.Duration) {
	deadline := time.now().add(timeout)
	for time.now() < deadline {
		nc.dispatcher.mu.lock()
		n := nc.dispatcher.jobs.len
		nc.dispatcher.mu.unlock()
		if n == 0 {
			return
		}
		time.sleep(time.millisecond)
	}
}
