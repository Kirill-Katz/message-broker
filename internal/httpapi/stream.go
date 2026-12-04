package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"lab4/internal/broker"
)

const defaultWriteTimeout = 5 * time.Second

func (a *API) stream(w http.ResponseWriter, r *http.Request, state *requestLog) {
	after, err := parseAfter(r.URL.Query())
	if err != nil {
		a.fail(w, state, http.StatusBadRequest, err.Error())
		return
	}
	subscription, err := a.Broker.Subscribe(state.topic, after)
	if err != nil {
		a.fail(w, state, http.StatusBadRequest, err.Error())
		return
	}
	defer subscription.Close()

	timeout := a.WriteTimeout
	if timeout <= 0 {
		timeout = defaultWriteTimeout
	}
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		a.fail(w, state, http.StatusInternalServerError, "streaming deadlines unsupported")
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.Header().Set("X-Subscription-Cursor", strconv.FormatInt(subscription.Cursor(), 10))
	state.status = http.StatusOK
	w.WriteHeader(http.StatusOK)
	// Flush headers before waiting for a message, even on an empty topic.
	if err := controller.Flush(); err != nil {
		state.result = err.Error()
		return
	}
	if err := controller.SetWriteDeadline(time.Time{}); err != nil {
		state.result = err.Error()
		return
	}

	encoder := json.NewEncoder(w)
	for {
		message, err := subscription.Next(r.Context())
		if err != nil {
			state.result = err.Error()
			return
		}
		state.id = message.ID
		err = writeStreamMessage(controller, encoder, message, timeout)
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

func parseAfter(query url.Values) (*int64, error) {
	values, present := query["after"]
	if !present {
		return nil, nil
	}
	if len(values) != 1 {
		return nil, fmt.Errorf("specify after once")
	}
	cursor, err := strconv.ParseInt(values[0], 10, 64)
	if err != nil || cursor < 0 {
		return nil, fmt.Errorf("after must be a nonnegative integer")
	}
	return &cursor, nil
}

// Apply a deadline only to the network write, never to idle subscription time.
// A failed deadline reset is reported only if the write itself succeeded.
func writeStreamMessage(controller *http.ResponseController, encoder *json.Encoder, message broker.Message, timeout time.Duration) (err error) {
	defer func() {
		if resetErr := controller.SetWriteDeadline(time.Time{}); err == nil {
			err = resetErr
		}
	}()
	if err = controller.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	if err = encoder.Encode(message); err != nil {
		return err
	}
	return controller.Flush()
}
