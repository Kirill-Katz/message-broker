package httpapi

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

// Pointers distinguish empty strings (valid) from missing/null fields (invalid).
type publishRequest struct {
	Sender *string `json:"sender"`
	Body   *string `json:"body"`
}

func (a *API) publish(w http.ResponseWriter, r *http.Request, state *requestLog) {
	credential, known := a.Tokens.Authenticate(r.Header.Values("Authorization"))
	if !known {
		w.Header().Set("WWW-Authenticate", "Bearer")
		a.fail(w, state, http.StatusUnauthorized, "missing or invalid bearer token")
		return
	}
	if !credential.Allows(state.topic) {
		a.fail(w, state, http.StatusForbidden, "publisher cannot publish to this topic")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, MaxRequestBytes)
	input, err := decodePublishRequest(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			a.fail(w, state, http.StatusRequestEntityTooLarge, "request body too large")
		} else {
			a.fail(w, state, http.StatusBadRequest, "invalid JSON: "+err.Error())
		}
		return
	}
	if input.Sender == nil || input.Body == nil {
		a.fail(w, state, http.StatusBadRequest, "sender and body must be strings")
		return
	}
	if *input.Sender != credential.Publisher {
		a.fail(w, state, http.StatusForbidden, "sender must match token publisher")
		return
	}

	message, err := a.Broker.Publish(state.topic, *input.Sender, *input.Body)
	if err != nil {
		a.Logger.Error("publish_failed", "client", r.RemoteAddr, "topic", state.topic, "id", 0, "result", err.Error())
		a.fail(w, state, http.StatusServiceUnavailable, "cannot persist message")
		return
	}
	state.id = message.ID
	a.respond(w, state, http.StatusAccepted, message)
}

// decodePublishRequest requires exactly one JSON value and rejects unknown
// fields. Reading to EOF also enforces the size limit on trailing whitespace.
func decodePublishRequest(body io.Reader) (publishRequest, error) {
	var input publishRequest
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil {
		return input, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		if err == nil {
			err = errors.New("body must contain exactly one JSON object")
		}
		return input, err
	}
	return input, nil
}
