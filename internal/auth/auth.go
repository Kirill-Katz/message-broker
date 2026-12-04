// Package auth loads and validates publisher credentials shared by all transports.
package auth

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"lab4/internal/broker"
)

type Credential struct {
	Token     string   `json:"token"`
	Publisher string   `json:"publisher"`
	Topics    []string `json:"topics"`
}

type Tokens map[string]Credential

// Authenticate accepts exactly one Authorization header with a bearer token.
func (tokens Tokens) Authenticate(headers []string) (Credential, bool) {
	if len(headers) != 1 {
		return Credential{}, false
	}
	fields := strings.Fields(headers[0])
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		return Credential{}, false
	}
	credential, known := tokens[fields[1]]
	return credential, known
}

// Allows reports whether this publisher may publish to the exact topic name.
func (c Credential) Allows(topic string) bool {
	return slices.Contains(c.Topics, topic)
}

// LoadTokens fails closed: malformed or empty configuration prevents startup.
func LoadTokens(path string) (Tokens, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var entries []Credential
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if err = d.Decode(&entries); err != nil {
		return nil, err
	}
	if err = d.Decode(new(any)); err != io.EOF {
		return nil, fmt.Errorf("token file must contain one JSON array")
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("token file is empty")
	}
	tokens := make(Tokens)
	for _, c := range entries {
		if c.Token == "" || strings.ContainsAny(c.Token, " \t\r\n") || strings.TrimSpace(c.Publisher) == "" || len(c.Publisher) > 200 || len(c.Topics) == 0 {
			return nil, fmt.Errorf("each credential needs a whitespace-free token, publisher and topics")
		}
		if _, exists := tokens[c.Token]; exists {
			return nil, fmt.Errorf("duplicate token")
		}
		for _, topic := range c.Topics {
			if !broker.ValidTopic(topic) {
				return nil, fmt.Errorf("invalid allowed topic %q", topic)
			}
		}
		tokens[c.Token] = c
	}
	return tokens, nil
}
