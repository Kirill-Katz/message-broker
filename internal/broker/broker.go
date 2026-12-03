// Package broker contains the transport-independent, persistent broker.
package broker

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

var ErrClosed = errors.New("broker closed")

type Message struct {
	ID     int64     `json:"id"`
	Topic  string    `json:"topic"`
	Sender string    `json:"sender"`
	Body   string    `json:"body"`
	Time   time.Time `json:"time"`
}

type TopicInfo struct {
	Topic string `json:"topic"`
	Size  int64  `json:"size"` // retained messages, not the transient queue length
}

type topic struct {
	mu          sync.Mutex
	messages    []Message
	delivered   int // messages removed from the background delivery queue
	wake        chan struct{}
	subscribers map[*Subscription]struct{}
}

type Broker struct {
	mu      sync.RWMutex
	topics  map[string]*topic
	store   *store
	stop    chan struct{}
	workers sync.WaitGroup
	closed  bool
}

func ValidTopic(s string) bool {
	if len(s) == 0 || len(s) > 100 {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return s != "." && s != ".."
}

func Open(dir string) (*Broker, error) {
	s, states, err := openStore(dir)
	if err != nil {
		return nil, err
	}
	b := &Broker{topics: make(map[string]*topic), store: s, stop: make(chan struct{})}
	for _, state := range states {
		t := b.newTopic(state.Topic)
		t.messages = state.Messages
		t.delivered = len(state.Messages) // retained history is available for explicit replay
	}
	return b, nil
}

// newTopic is called under the broker lock (or during single-threaded startup).
func (b *Broker) newTopic(name string) *topic {
	t := &topic{wake: make(chan struct{}, 1), subscribers: make(map[*Subscription]struct{})}
	b.topics[name] = t
	b.workers.Add(1)
	go func() {
		defer b.workers.Done()
		for {
			select {
			case <-b.stop:
				return
			case <-t.wake:
			}
			t.mu.Lock()
			// The retained history doubles as an ordered queue. Only this worker
			// consumes it; each stream keeps its own cursor for independent fanout.
			for t.delivered < len(t.messages) {
				t.delivered++
				for s := range t.subscribers {
					signal(s.wake)
				}
			}
			t.mu.Unlock()
		}
	}()
	return t
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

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
		t = b.newTopic(name)
	}
	return t, nil
}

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
	m := Message{ID: int64(len(t.messages)) + 1, Topic: name, Sender: sender, Body: body, Time: time.Now().UTC()}
	next := append(t.messages, m)
	committed, err := b.store.save(name, next)
	if committed {
		t.messages = next
		signal(t.wake)
	}
	if err != nil {
		return Message{}, fmt.Errorf("persist message: %w", err)
	}
	return m, nil
}

func (b *Broker) ListTopics() []TopicInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	result := make([]TopicInfo, 0, len(b.topics))
	for name, t := range b.topics {
		t.mu.Lock()
		result = append(result, TopicInfo{Topic: name, Size: int64(len(t.messages))})
		t.mu.Unlock()
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Topic < result[j].Topic })
	return result
}

// Subscription has one reader. Close may be called concurrently with Next.
// A cursor references retained messages, so slow readers need no private queue
// and never block other readers or a publisher on a network write.
type Subscription struct {
	topic  *topic
	broker *Broker
	cursor int64
	wake   chan struct{}
	closed bool // protected by topic.mu
}

// Subscribe defaults to messages accepted after registration. An explicit after
// cursor replays retained messages with id > after and then follows live ones.
func (b *Broker) Subscribe(name string, after *int64) (*Subscription, error) {
	t, err := b.getTopic(name)
	if err != nil {
		return nil, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return nil, ErrClosed
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	cursor := int64(len(t.messages))
	if after != nil {
		if *after < 0 || *after > cursor {
			return nil, fmt.Errorf("after must be between 0 and %d", cursor)
		}
		cursor = *after
	}
	s := &Subscription{topic: t, broker: b, cursor: cursor, wake: make(chan struct{}, 1)}
	t.subscribers[s] = struct{}{}
	return s, nil
}

func (s *Subscription) Next(ctx context.Context) (Message, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Message{}, err
		}
		select {
		case <-s.broker.stop:
			return Message{}, ErrClosed
		default:
		}
		s.topic.mu.Lock()
		if s.closed {
			s.topic.mu.Unlock()
			return Message{}, ErrClosed
		}
		if s.cursor < int64(s.topic.delivered) {
			m := s.topic.messages[s.cursor]
			s.cursor++
			s.topic.mu.Unlock()
			return m, nil
		}
		s.topic.mu.Unlock()
		select {
		case <-ctx.Done():
			return Message{}, ctx.Err()
		case <-s.broker.stop:
			return Message{}, ErrClosed
		case <-s.wake:
		}
	}
}

// Cursor is the last consumed ID, initially the subscription boundary.
func (s *Subscription) Cursor() int64 {
	s.topic.mu.Lock()
	defer s.topic.mu.Unlock()
	return s.cursor
}

func (s *Subscription) Close() {
	s.topic.mu.Lock()
	defer s.topic.mu.Unlock()
	if !s.closed {
		s.closed = true
		delete(s.topic.subscribers, s)
		signal(s.wake)
	}
}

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
