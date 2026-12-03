// Package client provides the shared HTTP protocol used by the console clients.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"lab4/internal/broker"
)

type Client struct {
	BaseURL string
	HTTP    *http.Client
}

func New(address string) (*Client, error) {
	u, err := url.Parse(address)
	if err != nil {
		return nil, err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil || (u.Path != "" && u.Path != "/") {
		return nil, fmt.Errorf("broker address must be an http(s) URL such as http://localhost:8080")
	}
	return &Client{BaseURL: strings.TrimRight(address, "/"), HTTP: &http.Client{}}, nil
}

func (c *Client) Publish(ctx context.Context, topic, sender, body, token string) (broker.Message, error) {
	if !broker.ValidTopic(topic) {
		return broker.Message{}, fmt.Errorf("invalid topic")
	}
	data, err := json.Marshal(map[string]string{"sender": sender, "body": body})
	if err != nil {
		return broker.Message{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/topics/"+topic+"/messages", bytes.NewReader(data))
	if err != nil {
		return broker.Message{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := c.HTTP.Do(req)
	if err != nil {
		return broker.Message{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusAccepted {
		return broker.Message{}, responseError(res)
	}
	var message broker.Message
	err = json.NewDecoder(res.Body).Decode(&message)
	return message, err
}

// Subscribe returns after the response headers arrive. The caller owns Body.
func (c *Client) Subscribe(ctx context.Context, topic string, after *int64) (*http.Response, error) {
	if !broker.ValidTopic(topic) {
		return nil, fmt.Errorf("invalid topic")
	}
	address := c.BaseURL + "/topics/" + topic + "/stream"
	if after != nil {
		address += fmt.Sprintf("?after=%d", *after)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, err
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode != http.StatusOK {
		defer res.Body.Close()
		return nil, responseError(res)
	}
	return res, nil
}

func responseError(res *http.Response) error {
	data, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
	return fmt.Errorf("broker returned %s: %s", res.Status, strings.TrimSpace(string(data)))
}
