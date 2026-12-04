// Package broker contains the transport-independent, persistent broker.
package broker

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

var ErrClosed = errors.New("broker closed")

// Broker owns the topic registry, persistence store and delivery workers.
// mu protects the registry and lifecycle. Publishing holds a read lock until
// persistence finishes, so Close cannot release the store while it is in use.
type Broker struct {
	mu      sync.RWMutex
	topics  map[string]*topic
	store   *store
	stop    chan struct{}
	workers sync.WaitGroup
	closed  bool
}

// Open exclusively locks the data directory and restores its topic histories.
func Open(dir string) (*Broker, error) {
	storage, snapshots, err := openStore(dir)
	if err != nil {
		return nil, err
	}
	b := &Broker{
		topics: make(map[string]*topic),
		store:  storage,
		stop:   make(chan struct{}),
	}
	for _, snapshot := range snapshots {
		b.newTopic(snapshot.Topic, snapshot.Messages)
	}
	return b, nil
}

// getTopic creates a topic on demand. Callers must recheck closed under mu
// before using it, because Close may run after this method releases the lock.
func (b *Broker) getTopic(name string) (*topic, error) {
	if !ValidTopic(name) {
		return nil, fmt.Errorf("invalid topic")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	t := b.topics[name]
	if t == nil {
		t = b.newTopic(name, nil)
	}
	return t, nil
}

// Publish persists and queues a message without waiting for subscribers.
func (b *Broker) Publish(name, sender, body string) (Message, error) {
	if strings.TrimSpace(sender) == "" || len(sender) > 200 {
		return Message{}, fmt.Errorf("sender must contain 1-200 bytes")
	}
	t, err := b.getTopic(name)
	if err != nil {
		return Message{}, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return Message{}, ErrClosed
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	message := Message{
		ID:     int64(len(t.messages)) + 1,
		Topic:  name,
		Sender: sender,
		Body:   body,
		Time:   time.Now().UTC(),
	}
	history := append(t.messages, message)
	committed, err := b.store.save(name, history)
	if committed {
		// Even if directory sync failed after rename, do not reuse this ID.
		t.messages = history
		signal(t.wake)
	}
	if err != nil {
		return Message{}, fmt.Errorf("persist message: %w", err)
	}
	return message, nil
}

// ListTopics returns retained sizes sorted by topic name.
func (b *Broker) ListTopics() []TopicInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	topics := make([]TopicInfo, 0, len(b.topics))
	for name, t := range b.topics {
		t.mu.Lock()
		topics = append(topics, TopicInfo{Topic: name, Size: int64(len(t.messages))})
		t.mu.Unlock()
	}
	sort.Slice(topics, func(i, j int) bool { return topics[i].Topic < topics[j].Topic })
	return topics
}

// Close stops delivery, wakes waiting subscriptions and releases the store lock.
func (b *Broker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	close(b.stop)
	b.mu.Unlock()

	b.workers.Wait()
	return b.store.close()
}
