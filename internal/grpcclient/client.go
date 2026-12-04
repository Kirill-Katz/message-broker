// Package grpcclient provides the shared gRPC protocol used by Part 2 clients.
package grpcclient

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	brokerv1 "lab4/gen/broker/v1"
	"lab4/internal/broker"
	"lab4/internal/grpcapi"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

type Client struct {
	connection *grpc.ClientConn
	api        brokerv1.BrokerClient
}

func New(address string) (*Client, error) {
	if strings.TrimSpace(address) == "" || strings.ContainsAny(address, "\r\n") {
		return nil, fmt.Errorf("broker address is required")
	}
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &Client{connection: connection, api: brokerv1.NewBrokerClient(connection)}, nil
}

func (c *Client) Close() error { return c.connection.Close() }

func (c *Client) Publish(ctx context.Context, topic, sender, body, token string) (*brokerv1.Message, error) {
	if !broker.ValidTopic(topic) {
		return nil, fmt.Errorf("invalid topic")
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	reply, err := c.api.Publish(ctx, &brokerv1.PublishRequest{Topic: topic, Sender: sender, Body: body})
	if err != nil {
		return nil, err
	}
	message := reply.GetMessage()
	if message == nil || reply.GetId() <= 0 || reply.GetId() != message.GetId() || message.GetTopic() != topic || message.GetSender() != sender || message.GetBody() != body || message.GetTime() == nil || !message.GetTime().IsValid() {
		return nil, fmt.Errorf("broker returned an invalid publish reply")
	}
	return message, nil
}

func (c *Client) Subscribe(ctx context.Context, topic string, after *int64) (brokerv1.Broker_SubscribeClient, int64, error) {
	if !broker.ValidTopic(topic) {
		return nil, 0, fmt.Errorf("invalid topic")
	}
	request := &brokerv1.SubscribeRequest{Topic: topic, AfterId: after}
	stream, err := c.api.Subscribe(ctx, request)
	if err != nil {
		return nil, 0, err
	}
	headers, err := stream.Header()
	if err != nil {
		return nil, 0, err
	}
	values := headers.Get(grpcapi.SubscriptionCursorHeader)
	if len(values) != 1 {
		return nil, 0, fmt.Errorf("broker omitted subscription cursor")
	}
	cursor, err := strconv.ParseInt(values[0], 10, 64)
	if err != nil || cursor < 0 {
		return nil, 0, fmt.Errorf("broker returned an invalid subscription cursor")
	}
	return stream, cursor, nil
}

func (c *Client) ListTopics(ctx context.Context) (*brokerv1.ListTopicsReply, error) {
	return c.api.ListTopics(ctx, &brokerv1.ListTopicsRequest{})
}
