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
	storage := &store{dir: dir, lock: lock}
	snapshots, err := loadSnapshots(dir)
	if err != nil {
		storage.close()
		return nil, nil, err
	}
	return storage, snapshots, nil
}

// loadSnapshots ignores temporary files left by interrupted replacements, but
// fails on invalid committed snapshots instead of silently losing history.
func loadSnapshots(dir string) ([]snapshot, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var snapshots []snapshot
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		var state snapshot
		if err := json.Unmarshal(data, &state); err != nil {
			return nil, fmt.Errorf("corrupt snapshot %s: %w", entry.Name(), err)
		}
		if !ValidTopic(state.Topic) || entry.Name() != topicFilename(state.Topic) {
			return nil, fmt.Errorf("invalid snapshot %s", entry.Name())
		}
		for i, m := range state.Messages {
			if m.ID != int64(i)+1 || m.Topic != state.Topic || m.Time.IsZero() || strings.TrimSpace(m.Sender) == "" {
				return nil, fmt.Errorf("invalid message %d in %s", i, entry.Name())
			}
		}
		snapshots = append(snapshots, state)
	}
	return snapshots, nil
}

func topicFilename(topic string) string {
	return hex.EncodeToString([]byte(topic)) + ".json"
}

// save writes a complete replacement, syncs it, atomically renames it and syncs
// the directory. A crash leaves either the previous or the new valid snapshot.
// committed distinguishes a failure before rename from an uncertain directory
// sync after rename, so the caller never reuses an already committed ID.
func (s *store) save(topic string, messages []Message) (committed bool, err error) {
	temporary, err := os.CreateTemp(s.dir, ".snapshot-*")
	if err != nil {
		return false, err
	}
	defer os.Remove(temporary.Name())
	defer temporary.Close()

	state := snapshot{Topic: topic, Messages: messages}
	if err := json.NewEncoder(temporary).Encode(state); err != nil {
		return false, err
	}
	if err := temporary.Sync(); err != nil {
		return false, err
	}
	if err := temporary.Close(); err != nil {
		return false, err
	}

	destination := filepath.Join(s.dir, topicFilename(topic))
	if err := os.Rename(temporary.Name(), destination); err != nil {
		return false, err
	}

	// From this point on the new snapshot is installed, even if syncing the
	// directory fails. The caller must not reuse the committed message ID.
	directory, err := os.Open(s.dir)
	if err != nil {
		return true, err
	}
	defer directory.Close()
	return true, directory.Sync()
}

func (s *store) close() error {
	// Closing releases the advisory lock. No explicit unlock-before-close window.
	return s.lock.Close()
}
