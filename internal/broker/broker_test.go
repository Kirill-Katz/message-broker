package broker

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func openTestBroker(t *testing.T) *Broker {
	t.Helper()
	b, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Close(); err != nil {
			t.Error(err)
		}
	})
	return b
}

func next(t *testing.T, s *Subscription) Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m, err := s.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestConcurrentPublishFanoutAndIsolation(t *testing.T) {
	b := openTestBroker(t)
	s1, _ := b.Subscribe("grades", nil)
	defer s1.Close()
	s2, _ := b.Subscribe("grades", nil)
	defer s2.Close()
	news, _ := b.Subscribe("news", nil)
	defer news.Close()
	const each = 30
	var wg sync.WaitGroup
	for p := 0; p < 2; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for n := 0; n < each; n++ {
				if _, err := b.Publish("grades", fmt.Sprintf("p%d", p), fmt.Sprintf("%d/%d", p, n)); err != nil {
					t.Error(err)
					return
				}
			}
		}(p)
	}
	wg.Wait()
	// Both subscribers deliberately did not read during publishing.
	seen := map[string]bool{}
	for id := int64(1); id <= each*2; id++ {
		a, c := next(t, s1), next(t, s2)
		if a.ID != id || a != c || a.Topic != "grades" || a.Time.IsZero() {
			t.Fatalf("bad fanout: %+v %+v", a, c)
		}
		if seen[a.Body] {
			t.Fatalf("duplicate body %s", a.Body)
		}
		seen[a.Body] = true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := news.Next(ctx); err != context.DeadlineExceeded {
		t.Fatalf("cross-topic delivery: %v", err)
	}
	m, err := b.Publish("news", "p", "independent sequence")
	if err != nil || m.ID != 1 {
		t.Fatalf("independent IDs: %+v %v", m, err)
	}
}

func TestNewOnlyReplayAndCancellation(t *testing.T) {
	b := openTestBroker(t)
	if _, err := b.Publish("grades", "teacher", "old"); err != nil {
		t.Fatal(err)
	}
	live, _ := b.Subscribe("grades", nil)
	defer live.Close()
	if live.Cursor() != 1 {
		t.Fatal("wrong subscription boundary")
	}
	if _, err := b.Publish("grades", "teacher", "new"); err != nil {
		t.Fatal(err)
	}
	if m := next(t, live); m.ID != 2 {
		t.Fatalf("live replayed old message: %+v", m)
	}
	zero := int64(0)
	replay, _ := b.Subscribe("grades", &zero)
	defer replay.Close()
	for id := int64(1); id <= 2; id++ {
		if m := next(t, replay); m.ID != id {
			t.Fatalf("bad replay: %+v", m)
		}
	}
	invalid := int64(3)
	if _, err := b.Subscribe("grades", &invalid); err == nil {
		t.Fatal("accepted future cursor")
	}
	live.Close()
	if _, err := live.Next(context.Background()); err != ErrClosed {
		t.Fatalf("closed subscription: %v", err)
	}
}

func TestPersistenceAndExclusiveDirectory(t *testing.T) {
	dir := t.TempDir()
	b, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); err == nil {
		t.Fatal("second broker acquired directory")
	}
	original, err := b.Publish("grades", "teacher", "retained")
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	// A partial temp file from an interrupted replacement is not a snapshot.
	if err := os.WriteFile(filepath.Join(dir, ".snapshot-orphan"), []byte(`{"partial":`), 0600); err != nil {
		t.Fatal(err)
	}
	b, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	zero := int64(0)
	s, _ := b.Subscribe("grades", &zero)
	defer s.Close()
	if got := next(t, s); got != original {
		t.Fatalf("message changed on disk: %+v %+v", got, original)
	}
	m, err := b.Publish("grades", "teacher", "next")
	if err != nil || m.ID != 2 {
		t.Fatalf("restart ID: %+v %v", m, err)
	}
	if got := b.ListTopics(); len(got) != 1 || got[0].Size != 2 {
		t.Fatalf("sizes: %+v", got)
	}
}

func TestFailedPersistenceDoesNotConsumeID(t *testing.T) {
	b := openTestBroker(t)
	dir := b.store.dir
	b.store.dir = filepath.Join(dir, "missing")
	if _, err := b.Publish("grades", "teacher", "not saved"); err == nil {
		t.Fatal("missing storage error")
	}
	b.store.dir = dir
	m, err := b.Publish("grades", "teacher", "saved")
	if err != nil || m.ID != 1 {
		t.Fatalf("failure consumed ID: %+v %v", m, err)
	}
}

func TestCorruptionFailsClosed(t *testing.T) {
	for _, content := range []string{`{`, `{"topic":"grades","messages":[{"id":2,"topic":"grades"}]}`} {
		t.Run(content, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, topicFilename("grades")), []byte(content), 0600); err != nil {
				t.Fatal(err)
			}
			if b, err := Open(dir); err == nil {
				b.Close()
				t.Fatal("silently accepted corrupt storage")
			}
		})
	}
}

func TestCloseWakesSubscriber(t *testing.T) {
	b := openTestBroker(t)
	s, _ := b.Subscribe("empty", nil)
	result := make(chan error, 1)
	go func() { _, err := s.Next(context.Background()); result <- err }()
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err != ErrClosed {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("subscriber stuck on shutdown")
	}
	if _, err := b.Publish("empty", "x", "x"); err != ErrClosed {
		t.Fatalf("publish after close: %v", err)
	}
}

// Run a real process, kill it while it is replacing a snapshot, then verify
// every acknowledged message survived and the next ID is continuous.
func TestSIGKILLRecovery(t *testing.T) {
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashHelperProcess$")
	cmd.Env = append(os.Environ(), "LAB4_CRASH_HELPER="+dir)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	scanner := bufio.NewScanner(stdout)
	acknowledged := 0
	for i := 0; i < 5; i++ {
		if !scanner.Scan() {
			t.Fatalf("helper exited: %v", scanner.Err())
		}
		acknowledged, err = strconv.Atoi(scanner.Text())
		if err != nil {
			t.Fatal(err)
		}
	}
	// Catch an in-progress temporary snapshot instead of relying on a sleep.
	deadline := time.Now().Add(5 * time.Second)
	writing := false
	for time.Now().Before(deadline) {
		files, _ := filepath.Glob(filepath.Join(dir, ".snapshot-*"))
		if len(files) > 0 {
			writing = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !writing {
		t.Fatal("did not observe snapshot write")
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	b, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	topics := b.ListTopics()
	if len(topics) != 1 || topics[0].Size < int64(acknowledged) {
		t.Fatalf("lost acknowledged messages: %+v acknowledged=%d", topics, acknowledged)
	}
	size := topics[0].Size
	m, err := b.Publish("grades", "teacher", "after crash")
	if err != nil || m.ID != size+1 {
		t.Fatalf("bad post-crash ID %+v %v", m, err)
	}
	data, err := os.ReadFile(filepath.Join(dir, topicFilename("grades")))
	if err != nil {
		t.Fatal(err)
	}
	var state snapshot
	if err := json.Unmarshal(data, &state); err != nil {
		t.Fatal(err)
	}
	for i, m := range state.Messages {
		if m.ID != int64(i)+1 {
			t.Fatalf("gap at %d", i)
		}
	}
}

func TestCrashHelperProcess(t *testing.T) {
	dir := os.Getenv("LAB4_CRASH_HELPER")
	if dir == "" {
		return
	}
	b, err := Open(dir)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	for {
		m, err := b.Publish("grades", "teacher", strings.Repeat("x", 128<<10))
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		fmt.Println(m.ID)
	}
}
