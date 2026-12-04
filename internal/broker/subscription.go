package broker

import (
	"context"
	"fmt"
)

// Subscription has one reader. Close and Cursor may be called concurrently with
// Next. Its mutable fields are protected by topic.mu.
//
// Each cursor references retained history, avoiding a private message queue for
// slow readers. No network operation happens while a broker lock is held.
type Subscription struct {
	topic  *topic
	broker *Broker
	cursor int64
	wake   chan struct{}
	closed bool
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
	subscription := &Subscription{
		topic: t, broker: b, cursor: cursor, wake: make(chan struct{}, 1),
	}
	t.subscribers[subscription] = struct{}{}
	return subscription, nil
}

// Next waits until the delivery worker makes the next message available.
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
			message := s.topic.messages[s.cursor]
			s.cursor++
			s.topic.mu.Unlock()
			return message, nil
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

// Close unregisters the subscription and wakes a blocked reader.
func (s *Subscription) Close() {
	s.topic.mu.Lock()
	defer s.topic.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	delete(s.topic.subscribers, s)
	signal(s.wake)
}
