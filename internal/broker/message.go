package broker

import "time"

// Message is a retained publication. IDs increase independently in each topic.
type Message struct {
	ID     int64     `json:"id"`
	Topic  string    `json:"topic"`
	Sender string    `json:"sender"`
	Body   string    `json:"body"`
	Time   time.Time `json:"time"`
}

// TopicInfo reports retained history, not the transient delivery queue size.
type TopicInfo struct {
	Topic string `json:"topic"`
	Size  int64  `json:"size"`
}

// ValidTopic accepts names that can be used as a single HTTP path segment.
func ValidTopic(name string) bool {
	if len(name) == 0 || len(name) > 100 || name == "." || name == ".." {
		return false
	}
	for _, char := range name {
		switch {
		case char >= 'a' && char <= 'z':
		case char >= 'A' && char <= 'Z':
		case char >= '0' && char <= '9':
		case char == '-', char == '_', char == '.':
		default:
			return false
		}
	}
	return true
}
