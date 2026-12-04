// Package auth loads and validates publisher credentials shared by all transports.
package auth

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"lab4/internal/broker"
)

type Credential struct {
	Token     string   `json:"token"`
	Publisher string   `json:"publisher"`
	Topics    []string `json:"topics"`
}

type Tokens map[string]Credential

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
