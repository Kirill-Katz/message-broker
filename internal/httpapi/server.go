// Package httpapi implements the lab HTTP API using only net/http.
package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"lab4/internal/broker"
)

const MaxRequestBytes = 1 << 20

type API struct {
	Broker       *broker.Broker
	Tokens       Tokens
	Logger       *slog.Logger
	WriteTimeout time.Duration
}

type requestLog struct {
	topic  string
	id     int64
	status int
	result string
}

func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	state := &requestLog{result: "ok"}
	// Log on receipt as well as completion: a stream can remain open for hours.
	a.Logger.Info("request_started", "client", r.RemoteAddr, "method", r.Method, "path", r.URL.Path, "topic", topicFromPath(r.URL.Path), "id", 0, "result", "received")
	defer func() {
		if recovered := recover(); recovered != nil {
			state.result = "internal panic"
			a.Logger.Error("request_panic", "client", r.RemoteAddr, "topic", state.topic, "id", state.id, "result", fmt.Sprint(recovered))
			if state.status == 0 {
				a.fail(w, state, 500, "internal server error")
			}
		}
		a.Logger.Info("request", "client", r.RemoteAddr, "method", r.Method, "path", r.URL.Path, "topic", state.topic, "id", state.id, "status", state.status, "result", state.result)
	}()
	if r.URL.Path == "/topics" {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			a.fail(w, state, 405, "method not allowed")
			return
		}
		state.status = 200
		if err := writeJSON(w, 200, a.Broker.ListTopics()); err != nil {
			state.result = err.Error()
		}
		return
	}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) != 3 || parts[0] != "topics" || (parts[2] != "messages" && parts[2] != "stream") || r.URL.Path != "/"+strings.Join(parts, "/") {
		a.fail(w, state, 404, "not found")
		return
	}
	state.topic = parts[1]
	if !broker.ValidTopic(state.topic) {
		a.fail(w, state, 400, "invalid topic: use 1-100 ASCII letters, digits, dots, hyphens or underscores")
		return
	}
	if parts[2] == "messages" {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			a.fail(w, state, 405, "method not allowed")
			return
		}
		a.publish(w, r, state)
	} else {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			a.fail(w, state, 405, "method not allowed")
			return
		}
		a.stream(w, r, state)
	}
}

func topicFromPath(path string) string {
	parts := strings.Split(path, "/")
	if len(parts) > 2 && parts[1] == "topics" {
		return parts[2]
	}
	return ""
}

func (a *API) publish(w http.ResponseWriter, r *http.Request, state *requestLog) {
	auth := r.Header.Values("Authorization")
	var credential Credential
	var known bool
	if len(auth) == 1 {
		fields := strings.Fields(auth[0])
		if len(fields) == 2 && strings.EqualFold(fields[0], "Bearer") {
			credential, known = a.Tokens[fields[1]]
		}
	}
	if !known {
		w.Header().Set("WWW-Authenticate", "Bearer")
		a.fail(w, state, 401, "missing or invalid bearer token")
		return
	}
	allowed := false
	for _, topic := range credential.Topics {
		if topic == state.topic {
			allowed = true
			break
		}
	}
	if !allowed {
		a.fail(w, state, 403, "publisher cannot publish to this topic")
		return
	}
	var input struct {
		Sender *string `json:"sender"`
		Body   *string `json:"body"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, MaxRequestBytes)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	err := d.Decode(&input)
	if err == nil {
		trailingErr := d.Decode(new(any))
		if trailingErr == nil {
			err = errors.New("body must contain exactly one JSON object")
		} else if trailingErr != io.EOF {
			err = trailingErr
		}
	}
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			a.fail(w, state, 413, "request body too large")
		} else {
			a.fail(w, state, 400, "invalid JSON: "+err.Error())
		}
		return
	}
	if input.Sender == nil || input.Body == nil {
		a.fail(w, state, 400, "sender and body must be strings")
		return
	}
	if *input.Sender != credential.Publisher {
		a.fail(w, state, 403, "sender must match token publisher")
		return
	}
	message, err := a.Broker.Publish(state.topic, *input.Sender, *input.Body)
	if err != nil {
		a.Logger.Error("publish_failed", "client", r.RemoteAddr, "topic", state.topic, "id", 0, "result", err.Error())
		a.fail(w, state, 503, "cannot persist message")
		return
	}
	state.id = message.ID
	state.status = 202
	if err := writeJSON(w, 202, message); err != nil {
		state.result = err.Error()
	}
}

func (a *API) stream(w http.ResponseWriter, r *http.Request, state *requestLog) {
	var after *int64
	if values, ok := r.URL.Query()["after"]; ok {
		if len(values) != 1 {
			a.fail(w, state, 400, "specify after once")
			return
		}
		n, err := strconv.ParseInt(values[0], 10, 64)
		if err != nil || n < 0 {
			a.fail(w, state, 400, "after must be a nonnegative integer")
			return
		}
		after = &n
	}
	subscription, err := a.Broker.Subscribe(state.topic, after)
	if err != nil {
		a.fail(w, state, 400, err.Error())
		return
	}
	defer subscription.Close()
	controller := http.NewResponseController(w)
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("X-Subscription-Cursor", strconv.FormatInt(subscription.Cursor(), 10))
	timeout := a.WriteTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	if err := controller.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		a.fail(w, state, 500, "streaming deadlines unsupported")
		return
	}
	state.status = 200
	w.WriteHeader(200)
	// Flush the headers immediately, even if there are no messages yet.
	if err := controller.Flush(); err != nil {
		state.result = err.Error()
		return
	}
	if err := controller.SetWriteDeadline(time.Time{}); err != nil {
		state.result = err.Error()
		return
	}
	for {
		message, err := subscription.Next(r.Context())
		if err != nil {
			state.result = err.Error()
			return
		}
		state.id = message.ID
		err = controller.SetWriteDeadline(time.Now().Add(timeout))
		if err == nil {
			err = json.NewEncoder(w).Encode(message)
		}
		if err == nil {
			err = controller.Flush()
		}
		// Do not apply a timeout to the idle time between messages.
		if clearErr := controller.SetWriteDeadline(time.Time{}); err == nil {
			err = clearErr
		}
		result := "ok"
		if err != nil {
			result = err.Error()
		}
		a.Logger.Info("delivery", "client", r.RemoteAddr, "topic", message.Topic, "id", message.ID, "result", result)
		if err != nil {
			state.result = result
			return
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	return json.NewEncoder(w).Encode(value)
}

func (a *API) fail(w http.ResponseWriter, state *requestLog, status int, message string) {
	state.status = status
	state.result = message
	_ = writeJSON(w, status, map[string]string{"error": message})
}
