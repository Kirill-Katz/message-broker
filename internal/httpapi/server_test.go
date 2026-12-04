package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"lab4/internal/broker"
	"lab4/internal/client"
	"lab4/internal/httpapi"
)

func setup(t *testing.T) (*broker.Broker, *httptest.Server, *client.Client) {
	t.Helper()
	b, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	api := &httpapi.API{Broker: b, Tokens: httpapi.Tokens{
		"teacher-token": {Publisher: "teacher", Topics: []string{"grades"}},
		"ana-token":     {Publisher: "Ana", Topics: []string{"grades", "news"}},
	}, Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), WriteTimeout: 100 * time.Millisecond}
	server := httptest.NewServer(api)
	t.Cleanup(func() { b.Close(); server.Close() })
	c, err := client.New(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	return b, server, c
}

func request(t *testing.T, server *httptest.Server, method, path, token, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { res.Body.Close() })
	return res
}

func TestAuthorizationAndValidation(t *testing.T) {
	_, server, _ := setup(t)
	cases := []struct {
		name, method, path, token, body string
		status                          int
	}{
		{"no token", "POST", "/topics/grades/messages", "", `{"sender":"teacher","body":"hi"}`, 401},
		{"unknown token", "POST", "/topics/grades/messages", "bad", `{}`, 401},
		{"forbidden topic", "POST", "/topics/news/messages", "teacher-token", `{"sender":"teacher","body":"hi"}`, 403},
		{"spoofed sender", "POST", "/topics/grades/messages", "teacher-token", `{"sender":"Ana","body":"hi"}`, 403},
		{"bad JSON", "POST", "/topics/grades/messages", "teacher-token", `{`, 400},
		{"null", "POST", "/topics/grades/messages", "teacher-token", `null`, 400},
		{"missing body", "POST", "/topics/grades/messages", "teacher-token", `{"sender":"teacher"}`, 400},
		{"null body", "POST", "/topics/grades/messages", "teacher-token", `{"sender":"teacher","body":null}`, 400},
		{"extra field", "POST", "/topics/grades/messages", "teacher-token", `{"sender":"teacher","body":"hi","id":9}`, 400},
		{"extra JSON", "POST", "/topics/grades/messages", "teacher-token", `{} {}`, 400},
		{"large body", "POST", "/topics/grades/messages", "teacher-token", `{"sender":"teacher","body":"` + strings.Repeat("x", httpapi.MaxRequestBytes) + `"}`, 413},
		{"trailing oversized whitespace", "POST", "/topics/grades/messages", "teacher-token", `{"sender":"teacher","body":"hi"}` + strings.Repeat(" ", httpapi.MaxRequestBytes), 413},
		{"invalid topic", "POST", "/topics/bad%20topic/messages", "teacher-token", `{}`, 400},
		{"wrong publish method", "GET", "/topics/grades/messages", "", "", 405},
		{"wrong list method", "POST", "/topics", "", "", 405},
		{"wrong stream method", "POST", "/topics/grades/stream", "", "", 405},
		{"unknown path", "GET", "/missing", "", "", 404},
		{"trailing slash", "GET", "/topics/grades/stream/", "", "", 404},
		{"repeated slash", "GET", "/topics//grades/stream", "", "", 404},
		{"empty topic", "GET", "/topics//stream", "", "", 400},
		{"negative cursor", "GET", "/topics/grades/stream?after=-1", "", "", 400},
		{"future cursor", "GET", "/topics/grades/stream?after=99", "", "", 400},
		{"duplicate cursor", "GET", "/topics/grades/stream?after=0&after=0", "", "", 400},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := request(t, server, tc.method, tc.path, tc.token, tc.body)
			if res.StatusCode != tc.status {
				data, _ := io.ReadAll(res.Body)
				t.Fatalf("status %d want %d: %s", res.StatusCode, tc.status, data)
			}
			if tc.status == 401 && res.Header.Get("WWW-Authenticate") != "Bearer" {
				t.Fatal("missing bearer challenge")
			}
			if tc.status == 405 && res.Header.Get("Allow") == "" {
				t.Fatal("missing Allow header")
			}
		})
	}
	res := request(t, server, "POST", "/topics/grades/messages", "teacher-token", `{"sender":"teacher","body":""}`)
	if res.StatusCode != 202 {
		t.Fatalf("broker did not survive bad requests: %d", res.StatusCode)
	}
	var m broker.Message
	if err := json.NewDecoder(res.Body).Decode(&m); err != nil {
		t.Fatal(err)
	}
	if m.ID != 1 || m.Topic != "grades" || m.Sender != "teacher" || m.Time.IsZero() {
		t.Fatalf("bad accepted message: %+v", m)
	}
}

func TestHandlerRecoversBeforeWritingResponse(t *testing.T) {
	// An intentionally missing broker panics in ListTopics. The directly
	// deferred request finalizer must recover and return a JSON error.
	api := &httpapi.API{Logger: slog.New(slog.NewJSONHandler(io.Discard, nil))}
	response := httptest.NewRecorder()
	api.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/topics", nil))
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status %d, want 500", response.Code)
	}
	var body map[string]string
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || body["error"] != "internal server error" {
		t.Fatalf("unexpected panic response: %s (%v)", response.Body.String(), err)
	}
}

func TestHTTPConcurrentPublishAndStreams(t *testing.T) {
	_, server, c := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s1, err := c.Subscribe(ctx, "grades", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Body.Close()
	s2, err := c.Subscribe(ctx, "grades", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Body.Close()
	if s1.Header.Get("Content-Type") != "application/x-ndjson" || s1.Header.Get("X-Subscription-Cursor") != "0" {
		t.Fatal("incorrect stream headers")
	}
	const each = 20
	type received struct {
		messages []broker.Message
		err      error
	}
	results := make(chan received, 2)
	for _, res := range []*http.Response{s1, s2} {
		go func(res *http.Response) {
			d := json.NewDecoder(res.Body)
			var messages []broker.Message
			for i := 0; i < 2*each; i++ {
				var m broker.Message
				if err := d.Decode(&m); err != nil {
					results <- received{err: err}
					return
				}
				messages = append(messages, m)
			}
			results <- received{messages: messages}
		}(res)
	}
	var wg sync.WaitGroup
	for p := 0; p < 2; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			sender, token := "teacher", "teacher-token"
			if p == 1 {
				sender, token = "Ana", "ana-token"
			}
			for n := 0; n < each; n++ {
				if _, err := c.Publish(ctx, "grades", sender, fmt.Sprintf("%d/%d", p, n), token); err != nil {
					t.Error(err)
					return
				}
			}
		}(p)
	}
	wg.Wait()
	var streams [2][]broker.Message
	for i := range streams {
		result := <-results
		if result.err != nil {
			t.Fatal(result.err)
		}
		streams[i] = result.messages
	}
	for i, m := range streams[0] {
		if m.ID != int64(i+1) || m != streams[1][i] {
			t.Fatalf("unordered or inconsistent streams at %d", i)
		}
	}
	res := request(t, server, "GET", "/topics", "", "")
	var topics []broker.TopicInfo
	if err := json.NewDecoder(res.Body).Decode(&topics); err != nil {
		t.Fatal(err)
	}
	if len(topics) != 1 || topics[0].Size != 2*each {
		t.Fatalf("bad sizes: %+v", topics)
	}
	// Disconnecting one stream leaves other streams and publishers usable.
	s1.Body.Close()
	if _, err := c.Publish(ctx, "grades", "teacher", "still live", "teacher-token"); err != nil {
		t.Fatal(err)
	}
	var m broker.Message
	if err := json.NewDecoder(s2.Body).Decode(&m); err != nil {
		t.Fatal(err)
	}
	if m.ID != 2*each+1 {
		t.Fatalf("lost message after peer disconnected: %+v", m)
	}
}

func TestHTTPReplayAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	tokens := httpapi.Tokens{"token": {Publisher: "teacher", Topics: []string{"grades"}}}
	start := func() (*broker.Broker, *httptest.Server, *client.Client) {
		b, err := broker.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(&httpapi.API{Broker: b, Tokens: tokens, Logger: slog.New(slog.NewJSONHandler(io.Discard, nil))})
		c, err := client.New(server.URL)
		if err != nil {
			t.Fatal(err)
		}
		return b, server, c
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b, s, c := start()
	original, err := c.Publish(ctx, "grades", "teacher", "before restart", "token")
	if err != nil {
		t.Fatal(err)
	}
	b.Close()
	s.Close()
	b, s, c = start()
	defer s.Close()
	defer b.Close()
	zero := int64(0)
	stream, err := c.Subscribe(ctx, "grades", &zero)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Body.Close()
	var m broker.Message
	decoder := json.NewDecoder(stream.Body)
	if err := decoder.Decode(&m); err != nil {
		t.Fatal(err)
	}
	if m != original {
		t.Fatalf("replay changed message: %+v %+v", m, original)
	}
	second, err := c.Publish(ctx, "grades", "teacher", "after restart", "token")
	if err != nil {
		t.Fatal(err)
	}
	if err := decoder.Decode(&m); err != nil {
		t.Fatal(err)
	}
	if second.ID != 2 || m != second {
		t.Fatalf("broken resumed stream: %+v %+v", second, m)
	}
}

func TestLogsIncludeRequestsAndDeliveries(t *testing.T) {
	b, err := broker.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	// slog serializes concurrent writes; read the buffer only after server shutdown.
	var log bytes.Buffer
	api := &httpapi.API{Broker: b, Tokens: httpapi.Tokens{"token": {Publisher: "teacher", Topics: []string{"grades"}}}, Logger: slog.New(slog.NewJSONHandler(&log, nil))}
	server := httptest.NewServer(api)
	c, _ := client.New(server.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := c.Subscribe(ctx, "grades", nil)
	if err != nil {
		server.Close()
		t.Fatal(err)
	}
	if _, err := c.Publish(ctx, "grades", "teacher", "logged", "token"); err != nil {
		t.Fatal(err)
	}
	var m broker.Message
	if err := json.NewDecoder(stream.Body).Decode(&m); err != nil {
		t.Fatal(err)
	}
	stream.Body.Close()
	b.Close()
	server.Close()
	foundDelivery, foundRequest := false, false
	for _, line := range strings.Split(strings.TrimSpace(log.String()), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"time", "client", "topic", "id", "result"} {
			if _, ok := entry[key]; !ok {
				t.Fatalf("log missing %s: %s", key, line)
			}
		}
		if entry["msg"] == "delivery" && entry["id"] == float64(1) && entry["result"] == "ok" {
			foundDelivery = true
		}
		if entry["msg"] == "request" && entry["status"] == float64(202) {
			foundRequest = true
		}
	}
	if !foundDelivery || !foundRequest {
		t.Fatalf("missing log entries: %s", log.String())
	}
}

// A blocked network writer must not hold any broker lock or delay a peer.
// Its deadline eventually fails, at which point the handler unregisters it.
type blockedWriter struct {
	*httptest.ResponseRecorder
	ready    chan struct{}
	started  chan struct{}
	once     sync.Once
	deadline time.Time
}

func (w *blockedWriter) Flush()                                    { w.ResponseRecorder.Flush(); w.once.Do(func() { close(w.ready) }) }
func (w *blockedWriter) SetWriteDeadline(deadline time.Time) error { w.deadline = deadline; return nil }
func (w *blockedWriter) Write(p []byte) (int, error) {
	close(w.started)
	time.Sleep(time.Until(w.deadline))
	return 0, os.ErrDeadlineExceeded
}

func TestBlockedSubscriberDoesNotBlockOthers(t *testing.T) {
	b, _, c := setup(t)
	api := &httpapi.API{Broker: b, Tokens: httpapi.Tokens{}, Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)), WriteTimeout: 300 * time.Millisecond}
	writer := &blockedWriter{ResponseRecorder: httptest.NewRecorder(), ready: make(chan struct{}), started: make(chan struct{})}
	done := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := httptest.NewRequest("GET", "/topics/grades/stream", nil).WithContext(ctx)
	go func() { api.ServeHTTP(writer, req); close(done) }()
	<-writer.ready
	healthy, err := c.Subscribe(ctx, "grades", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer healthy.Body.Close()
	if _, err := c.Publish(ctx, "grades", "teacher", "one", "teacher-token"); err != nil {
		t.Fatal(err)
	}
	<-writer.started
	// A second publish is accepted even while the first delivery is blocked.
	if _, err := c.Publish(ctx, "grades", "teacher", "two", "teacher-token"); err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(healthy.Body)
	for id := int64(1); id <= 2; id++ {
		var m broker.Message
		if err := decoder.Decode(&m); err != nil {
			t.Fatal(err)
		}
		if m.ID != id {
			t.Fatalf("bad peer delivery %+v", m)
		}
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("failed subscriber was not disconnected")
	}
}

func TestLoadTokens(t *testing.T) {
	for _, body := range []string{`[]`, `{}`, `null`, `[{"token":"t","publisher":"p","topics":[]}]`, `[{"token":"t","publisher":"p","topics":["bad topic"]}]`, `[{"token":"t","publisher":"p","topics":["a"]},{"token":"t","publisher":"q","topics":["b"]}]`, `[{"token":"t","publisher":"p","topics":["a"],"typo":true}]`, `[] []`} {
		dir := t.TempDir()
		path := filepath.Join(dir, "tokens.json")
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := httpapi.LoadTokens(path); err == nil {
			t.Errorf("accepted invalid tokens: %s", body)
		}
	}
	path := filepath.Join(t.TempDir(), "tokens.json")
	if err := os.WriteFile(path, []byte(`[{"token":"t","publisher":"p","topics":["a","b"]}]`), 0600); err != nil {
		t.Fatal(err)
	}
	tokens, err := httpapi.LoadTokens(path)
	if err != nil || tokens["t"].Publisher != "p" {
		t.Fatalf("valid config rejected: %+v %v", tokens, err)
	}
}
