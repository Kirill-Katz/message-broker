package broker

import "sync"

// topic.mu protects all fields except wake, which is a concurrency-safe signal.
// Lock order throughout the package is Broker.mu before topic.mu.
type topic struct {
	mu          sync.Mutex
	messages    []Message
	delivered   int // history entries consumed by the delivery worker
	wake        chan struct{}
	subscribers map[*Subscription]struct{}
}

// newTopic requires Broker.mu, except during single-threaded startup.
// Restored history is already available for replay before the worker starts.
func (b *Broker) newTopic(name string, history []Message) *topic {
	t := &topic{
		messages:    history,
		delivered:   len(history),
		wake:        make(chan struct{}, 1),
		subscribers: make(map[*Subscription]struct{}),
	}
	b.topics[name] = t
	b.workers.Add(1)
	go b.deliver(t)
	return t
}

// deliver consumes the ordered queue without performing network I/O. Stream
// readers use their own cursors into history, so one cannot hold up another.
func (b *Broker) deliver(t *topic) {
	defer b.workers.Done()
	for {
		select {
		case <-b.stop:
			return
		case <-t.wake:
		}

		t.mu.Lock()
		for t.delivered < len(t.messages) {
			t.delivered++
			for subscription := range t.subscribers {
				signal(subscription.wake)
			}
		}
		t.mu.Unlock()
	}
}

// Signals coalesce: the receiver checks its cursor, not the number of wakeups.
func signal(wake chan struct{}) {
	select {
	case wake <- struct{}{}:
	default:
	}
}
