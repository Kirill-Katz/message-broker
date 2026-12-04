// Package grpcapi implements Part 2 of the laboratory work.
package grpcapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	brokerv1 "lab4/gen/broker/v1"
	"lab4/internal/auth"
	"lab4/internal/broker"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const SubscriptionCursorHeader = "subscription-cursor"

type Server struct {
	brokerv1.UnimplementedBrokerServer
	Broker *broker.Broker
	Tokens auth.Tokens
	Logger *slog.Logger
}

func (s *Server) Publish(ctx context.Context, request *brokerv1.PublishRequest) (reply *brokerv1.PublishReply, err error) {
	client := clientAddress(ctx)
	topic := request.GetTopic()
	s.log("request_started", client, topic, 0, "Publish")
	defer func() { s.log("request", client, topic, replyID(reply), status.Code(err).String()) }()

	if !broker.ValidTopic(topic) {
		return nil, status.Error(codes.InvalidArgument, "invalid topic")
	}
	credential, authErr := s.authorize(ctx, topic)
	if authErr != nil {
		return nil, authErr
	}
	if request.GetSender() != credential.Publisher {
		return nil, status.Error(codes.PermissionDenied, "sender must match token publisher")
	}
	message, publishErr := s.Broker.Publish(topic, request.GetSender(), request.GetBody())
	if publishErr != nil {
		if errors.Is(publishErr, broker.ErrClosed) {
			return nil, status.Error(codes.Unavailable, "broker is shutting down")
		}
		if !broker.ValidTopic(topic) || strings.Contains(publishErr.Error(), "sender must") {
			return nil, status.Error(codes.InvalidArgument, publishErr.Error())
		}
		return nil, status.Error(codes.Unavailable, "cannot persist message")
	}
	converted := toProto(message)
	return &brokerv1.PublishReply{Id: message.ID, Message: converted}, nil
}

func (s *Server) Subscribe(request *brokerv1.SubscribeRequest, stream brokerv1.Broker_SubscribeServer) (err error) {
	ctx := stream.Context()
	client := clientAddress(ctx)
	topicName := request.GetTopic()
	s.log("request_started", client, topicName, 0, "Subscribe")
	var lastID int64
	defer func() { s.log("request", client, topicName, lastID, status.Code(err).String()) }()

	var after *int64
	if request.AfterId != nil {
		value := request.GetAfterId()
		after = &value
	}
	subscription, subscribeErr := s.Broker.Subscribe(topicName, after)
	if subscribeErr != nil {
		if errors.Is(subscribeErr, broker.ErrClosed) {
			return status.Error(codes.Unavailable, "broker is shutting down")
		}
		return status.Error(codes.InvalidArgument, subscribeErr.Error())
	}
	defer subscription.Close()
	if headerErr := stream.SendHeader(metadata.Pairs(SubscriptionCursorHeader, fmt.Sprint(subscription.Cursor()))); headerErr != nil {
		return headerErr
	}
	for {
		message, nextErr := subscription.Next(ctx)
		if nextErr != nil {
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}
			if errors.Is(nextErr, broker.ErrClosed) {
				return status.Error(codes.Unavailable, "broker is shutting down")
			}
			return status.Error(codes.Internal, nextErr.Error())
		}
		lastID = message.ID
		sendErr := stream.Send(toProto(message))
		result := "ok"
		if sendErr != nil {
			result = status.Code(sendErr).String()
		}
		s.log("delivery", client, message.Topic, message.ID, result)
		if sendErr != nil {
			return sendErr
		}
	}
}

func (s *Server) ListTopics(ctx context.Context, _ *brokerv1.ListTopicsRequest) (reply *brokerv1.ListTopicsReply, err error) {
	client := clientAddress(ctx)
	s.log("request_started", client, "", 0, "ListTopics")
	defer func() { s.log("request", client, "", 0, status.Code(err).String()) }()
	items := s.Broker.ListTopics()
	reply = &brokerv1.ListTopicsReply{Topics: make([]*brokerv1.Topic, 0, len(items))}
	for _, item := range items {
		reply.Topics = append(reply.Topics, &brokerv1.Topic{Topic: item.Topic, Size: item.Size})
	}
	return reply, nil
}

func (s *Server) authorize(ctx context.Context, topic string) (auth.Credential, error) {
	values := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(values) != 1 {
		return auth.Credential{}, status.Error(codes.Unauthenticated, "missing or invalid bearer token")
	}
	fields := strings.Fields(values[0])
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") {
		return auth.Credential{}, status.Error(codes.Unauthenticated, "missing or invalid bearer token")
	}
	credential, ok := s.Tokens[fields[1]]
	if !ok {
		return auth.Credential{}, status.Error(codes.Unauthenticated, "missing or invalid bearer token")
	}
	for _, allowed := range credential.Topics {
		if allowed == topic {
			return credential, nil
		}
	}
	return auth.Credential{}, status.Error(codes.PermissionDenied, "publisher cannot publish to this topic")
}

func toProto(message broker.Message) *brokerv1.Message {
	return &brokerv1.Message{Id: message.ID, Topic: message.Topic, Sender: message.Sender, Body: message.Body, Time: timestamppb.New(message.Time)}
}

func replyID(reply *brokerv1.PublishReply) int64 {
	if reply == nil {
		return 0
	}
	return reply.GetId()
}

func clientAddress(ctx context.Context) string {
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		return p.Addr.String()
	}
	return "unknown"
}

func (s *Server) log(message, client, topic string, id int64, result string) {
	if s.Logger != nil {
		s.Logger.Info(message, "client", client, "topic", topic, "id", id, "result", result)
	}
}
