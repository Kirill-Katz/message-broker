// Package httpapi implements the lab HTTP API using only net/http.
package httpapi

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"lab4/internal/broker"
)

const MaxRequestBytes = 1 << 20

// API serves the HTTP transport. Configure it before accepting requests;
// dependencies and credentials must remain unchanged while it is serving.
type API struct {
	Broker       *broker.Broker
	Tokens       Tokens
	Logger       *slog.Logger
	WriteTimeout time.Duration
}

// requestLog is owned by a single request, including its streaming deliveries.
type requestLog struct {
	topic  string
	id     int64
	status int
	result string
}

func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	state := &requestLog{result: "ok"}
	// An open stream may not complete for hours, so log its arrival too.
	a.Logger.Info("request_started", "client", r.RemoteAddr, "method", r.Method, "path", r.URL.Path, "topic", topicFromPath(r.URL.Path), "id", 0, "result", "received")
	defer a.finishRequest(w, r, state)

	if r.URL.Path == "/topics" {
		if a.requireMethod(w, r, state, http.MethodGet) {
			a.respond(w, state, http.StatusOK, a.Broker.ListTopics())
		}
		return
	}

	// A topic endpoint is exactly /topics/{topic}/{messages|stream}.
	// Splitting without trimming also rejects trailing or repeated slashes.
	parts := strings.Split(r.URL.Path, "/")
	if len(parts) != 4 || parts[0] != "" || parts[1] != "topics" || (parts[3] != "messages" && parts[3] != "stream") {
		a.fail(w, state, http.StatusNotFound, "not found")
		return
	}
	state.topic = parts[2]
	if !broker.ValidTopic(state.topic) {
		a.fail(w, state, http.StatusBadRequest, "invalid topic: use 1-100 ASCII letters, digits, dots, hyphens or underscores")
		return
	}

	switch parts[3] {
	case "messages":
		if a.requireMethod(w, r, state, http.MethodPost) {
			a.publish(w, r, state)
		}
	case "stream":
		if a.requireMethod(w, r, state, http.MethodGet) {
			a.stream(w, r, state)
		}
	}
}

// Called directly by defer so recover can catch a handler panic. An error body
// can only be sent before headers have been committed (status is still zero).
func (a *API) finishRequest(w http.ResponseWriter, r *http.Request, state *requestLog) {
	if recovered := recover(); recovered != nil {
		state.result = "internal panic"
		a.Logger.Error("request_panic", "client", r.RemoteAddr, "topic", state.topic, "id", state.id, "result", fmt.Sprint(recovered))
		if state.status == 0 {
			a.fail(w, state, http.StatusInternalServerError, "internal server error")
		}
	}
	a.Logger.Info("request", "client", r.RemoteAddr, "method", r.Method, "path", r.URL.Path, "topic", state.topic, "id", state.id, "status", state.status, "result", state.result)
}

func topicFromPath(path string) string {
	parts := strings.Split(path, "/")
	if len(parts) > 2 && parts[1] == "topics" {
		return parts[2]
	}
	return ""
}

func (a *API) requireMethod(w http.ResponseWriter, r *http.Request, state *requestLog, method string) bool {
	if r.Method == method {
		return true
	}
	w.Header().Set("Allow", method)
	a.fail(w, state, http.StatusMethodNotAllowed, "method not allowed")
	return false
}

func (a *API) respond(w http.ResponseWriter, state *requestLog, status int, value any) {
	state.status = status
	if err := writeJSON(w, status, value); err != nil {
		state.result = err.Error()
	}
}

func (a *API) fail(w http.ResponseWriter, state *requestLog, status int, message string) {
	state.status = status
	state.result = message
	_ = writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	return json.NewEncoder(w).Encode(value)
}
