package broker

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// A store is exclusively owned by one broker process. flock is released even
// after SIGKILL, unlike a lock file whose mere existence is used as the lock.
// This implementation targets Linux and macOS.
type store struct {
	dir  string
	lock *os.File
}

type snapshot struct {
	Topic    string    `json:"topic"`
	Messages []Message `json:"messages"`
}

func openStore(dir string) (*store, []snapshot, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, nil, err
	}
	lock, err := os.OpenFile(filepath.Join(dir, ".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, nil, err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, nil, fmt.Errorf("data directory already in use: %w", err)
	}
	s := &store{dir: dir, lock: lock}
	fail := func(err error) (*store, []snapshot, error) { s.close(); return nil, nil, err }
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fail(err)
	}
	var snapshots []snapshot
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return fail(err)
		}
		var state snapshot
		if err := json.Unmarshal(data, &state); err != nil {
			return fail(fmt.Errorf("corrupt snapshot %s: %w", entry.Name(), err))
		}
		if !ValidTopic(state.Topic) || entry.Name() != topicFilename(state.Topic) {
			return fail(fmt.Errorf("invalid snapshot %s", entry.Name()))
		}
		for i, m := range state.Messages {
			if m.ID != int64(i)+1 || m.Topic != state.Topic || m.Time.IsZero() || strings.TrimSpace(m.Sender) == "" {
				return fail(fmt.Errorf("invalid message %d in %s", i, entry.Name()))
			}
		}
		snapshots = append(snapshots, state)
	}
	return s, snapshots, nil
}

func topicFilename(topic string) string { return hex.EncodeToString([]byte(topic)) + ".json" }

// save writes a complete replacement, syncs it, atomically renames it and syncs
// the directory. A crash leaves either the previous or the new valid snapshot.
// committed distinguishes a failure before rename from an uncertain directory
// sync after rename, so the caller never reuses an already committed ID.
func (s *store) save(topic string, messages []Message) (committed bool, err error) {
	f, err := os.CreateTemp(s.dir, ".snapshot-*")
	if err != nil {
		return false, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err = json.NewEncoder(f).Encode(snapshot{Topic: topic, Messages: messages}); err != nil {
		return false, err
	}
	if err = f.Sync(); err != nil {
		return false, err
	}
	if err = f.Close(); err != nil {
		return false, err
	}
	if err = os.Rename(f.Name(), filepath.Join(s.dir, topicFilename(topic))); err != nil {
		return false, err
	}
	d, err := os.Open(s.dir)
	if err != nil {
		return true, err
	}
	defer d.Close()
	return true, d.Sync()
}

func (s *store) close() error {
	// Closing releases the advisory lock. No explicit unlock-before-close window.
	return s.lock.Close()
}
