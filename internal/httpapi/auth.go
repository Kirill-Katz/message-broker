package httpapi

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

// authenticate accepts exactly one Authorization header with a bearer token.
func (tokens Tokens) authenticate(headers []string) (Credential, bool) {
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

func (c Credential) allows(topic string) bool {
	return slices.Contains(c.Topics, topic)
}

// LoadTokens fails closed: malformed/empty configuration prevents startup.
func LoadTokens(path string) (Tokens, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var entries []Credential
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&entries); err != nil {
		return nil, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, fmt.Errorf("token file must contain one JSON array")
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("token file is empty")
	}
	tokens := make(Tokens)
	for _, credential := range entries {
		validToken := credential.Token != "" && !strings.ContainsAny(credential.Token, " \t\r\n")
		validPublisher := strings.TrimSpace(credential.Publisher) != "" && len(credential.Publisher) <= 200
		if !validToken || !validPublisher || len(credential.Topics) == 0 {
			return nil, fmt.Errorf("each credential needs a whitespace-free token, publisher and topics")
		}
		if _, exists := tokens[credential.Token]; exists {
			return nil, fmt.Errorf("duplicate token")
		}
		for _, topic := range credential.Topics {
			if !broker.ValidTopic(topic) {
				return nil, fmt.Errorf("invalid allowed topic %q", topic)
			}
		}
		tokens[credential.Token] = credential
	}
	return tokens, nil
}
