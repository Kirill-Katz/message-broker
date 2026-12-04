package grpcapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	brokerv1 "lab4/gen/broker/v1"
	"lab4/internal/auth"
	"lab4/internal/broker"
	"lab4/internal/grpcapi"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type testService struct {
	core       *broker.Broker
	server     *grpc.Server
	listener   *bufconn.Listener
	connection *grpc.ClientConn
	client     brokerv1.BrokerClient
}

func startService(t *testing.T, dataDir string, logs io.Writer) *testService {
	t.Helper()
	core, err := broker.Open(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	brokerv1.RegisterBrokerServer(server, &grpcapi.Server{
		Broker: core,
		Tokens: auth.Tokens{
			"teacher-token": {Publisher: "teacher", Topics: []string{"grades"}},
			"ana-token":     {Publisher: "Ana", Topics: []string{"grades", "news"}},
		},
		Logger: slog.New(slog.NewJSONHandler(logs, nil)),
	})
	go func() { _ = server.Serve(listener) }()
	connection, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		server.Stop()
		core.Close()
		t.Fatal(err)
	}
	service := &testService{core: core, server: server, listener: listener, connection: connection, client: brokerv1.NewBrokerClient(connection)}
	t.Cleanup(service.close)
	return service
}

func (s *testService) close() {
	// Wake subscriptions, then wait for handlers (including deferred logging)
	// before callers inspect or reuse the log writer.
	_ = s.core.Close()
	s.server.GracefulStop()
	_ = s.connection.Close()
	_ = s.listener.Close()
}

func authorized(ctx context.Context, token string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
}

func publish(ctx context.Context, client brokerv1.BrokerClient, token, sender, body string) (*brokerv1.Message, error) {
	reply, err := client.Publish(authorized(ctx, token), &brokerv1.PublishRequest{Topic: "grades", Sender: sender, Body: body})
	if err != nil {
		return nil, err
	}
	return reply.GetMessage(), nil
}

func TestConcurrentPublishFanoutAndListTopics(t *testing.T) {
	service := startService(t, t.TempDir(), io.Discard)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s1, err := service.client.Subscribe(ctx, &brokerv1.SubscribeRequest{Topic: "grades"})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := service.client.Subscribe(ctx, &brokerv1.SubscribeRequest{Topic: "grades"})
	if err != nil {
		t.Fatal(err)
	}
	for _, stream := range []brokerv1.Broker_SubscribeClient{s1, s2} {
		headers, headerErr := stream.Header()
		if headerErr != nil || len(headers.Get(grpcapi.SubscriptionCursorHeader)) != 1 {
			t.Fatalf("missing cursor header: %v %v", headers, headerErr)
		}
	}
	const messagesPerPublisher = 20
	var publishers sync.WaitGroup
	for publisher := 0; publisher < 2; publisher++ {
		publishers.Add(1)
		go func(publisher int) {
			defer publishers.Done()
			token, sender := "teacher-token", "teacher"
			if publisher == 1 {
				token, sender = "ana-token", "Ana"
			}
			for n := 0; n < messagesPerPublisher; n++ {
				if _, publishErr := publish(ctx, service.client, token, sender, fmt.Sprintf("%d/%d", publisher, n)); publishErr != nil {
					t.Error(publishErr)
					return
				}
			}
		}(publisher)
	}
	publishers.Wait()
	streams := []brokerv1.Broker_SubscribeClient{s1, s2}
	received := make([][]*brokerv1.Message, len(streams))
	for streamIndex, stream := range streams {
		for id := int64(1); id <= 2*messagesPerPublisher; id++ {
			message, receiveErr := stream.Recv()
			if receiveErr != nil {
				t.Fatal(receiveErr)
			}
			if message.GetId() != id || message.GetTopic() != "grades" || message.GetTime() == nil || !message.GetTime().IsValid() {
				t.Fatalf("invalid message: %+v", message)
			}
			received[streamIndex] = append(received[streamIndex], message)
		}
	}
	for i := range received[0] {
		if received[0][i].String() != received[1][i].String() {
			t.Fatalf("subscribers received different message %d", i+1)
		}
	}
	topics, err := service.client.ListTopics(ctx, &brokerv1.ListTopicsRequest{})
	if err != nil || len(topics.GetTopics()) != 1 || topics.GetTopics()[0].GetSize() != 2*messagesPerPublisher {
		t.Fatalf("bad topic list: %+v %v", topics, err)
	}
}

func TestAuthorizationStatusCodes(t *testing.T) {
	service := startService(t, t.TempDir(), io.Discard)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tests := []struct {
		name, token, topic, sender string
		code                       codes.Code
	}{
		{"missing token", "", "grades", "teacher", codes.Unauthenticated},
		{"unknown token", "unknown", "grades", "teacher", codes.Unauthenticated},
		{"forbidden topic", "teacher-token", "news", "teacher", codes.PermissionDenied},
		{"spoofed sender", "teacher-token", "grades", "Ana", codes.PermissionDenied},
		{"invalid topic", "teacher-token", "bad topic", "teacher", codes.InvalidArgument},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requestContext := ctx
			if test.token != "" {
				requestContext = authorized(requestContext, test.token)
			}
			_, err := service.client.Publish(requestContext, &brokerv1.PublishRequest{Topic: test.topic, Sender: test.sender, Body: "hello"})
			if status.Code(err) != test.code {
				t.Fatalf("code %s, want %s: %v", status.Code(err), test.code, err)
			}
		})
	}
	if _, err := publish(ctx, service.client, "teacher-token", "teacher", "still running"); err != nil {
		t.Fatalf("server did not survive rejected requests: %v", err)
	}
}

func TestReplayAfterRestartAndLogs(t *testing.T) {
	dataDir := t.TempDir()
	var logs bytes.Buffer
	first := startService(t, dataDir, &logs)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	original, err := publish(ctx, first.client, "teacher-token", "teacher", "before restart")
	if err != nil {
		t.Fatal(err)
	}
	first.close()
	second := startService(t, dataDir, &logs)
	zero := int64(0)
	stream, err := second.client.Subscribe(ctx, &brokerv1.SubscribeRequest{Topic: "grades", AfterId: &zero})
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if replayed.String() != original.String() {
		t.Fatalf("replayed message changed: %v %v", replayed, original)
	}
	secondMessage, err := publish(ctx, second.client, "teacher-token", "teacher", "after restart")
	if err != nil {
		t.Fatal(err)
	}
	live, err := stream.Recv()
	if err != nil || secondMessage.GetId() != 2 || live.String() != secondMessage.String() {
		t.Fatalf("continuous IDs or stream failed: %v %v %v", secondMessage, live, err)
	}
	cancel()
	second.close()
	foundRequest, foundDelivery := false, false
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var entry map[string]any
		if jsonErr := json.Unmarshal([]byte(line), &entry); jsonErr != nil {
			t.Fatal(jsonErr)
		}
		for _, key := range []string{"time", "client", "topic", "id", "result"} {
			if _, ok := entry[key]; !ok {
				t.Fatalf("log missing %s: %s", key, line)
			}
		}
		if entry["msg"] == "request" {
			foundRequest = true
		}
		if entry["msg"] == "delivery" && entry["result"] == "ok" {
			foundDelivery = true
		}
	}
	if !foundRequest || !foundDelivery {
		t.Fatalf("missing request or delivery log: %s", logs.String())
	}
}
