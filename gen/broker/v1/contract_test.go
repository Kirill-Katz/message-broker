package brokerv1_test

import (
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	brokerv1 "lab4/gen/broker/v1"
)

func TestGeneratedContract(t *testing.T) {
	original := &brokerv1.Message{Id: 1, Topic: "grades", Sender: "teacher", Body: "hello", Time: timestamppb.New(time.Now())}
	data, err := proto.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var decoded brokerv1.Message
	if err := proto.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(original, &decoded) {
		t.Fatal("protobuf round-trip changed message")
	}
	// An absent cursor and an explicit zero have different semantics.
	zero := int64(0)
	if proto.Equal(&brokerv1.SubscribeRequest{Topic: "grades"}, &brokerv1.SubscribeRequest{Topic: "grades", AfterId: &zero}) {
		t.Fatal("cursor presence lost")
	}
	service := brokerv1.File_broker_proto.Services().ByName("Broker")
	if service == nil || service.Methods().Len() != 3 || !service.Methods().ByName("Subscribe").IsStreamingServer() {
		t.Fatal("incorrect service contract")
	}
	if brokerv1.Broker_ServiceDesc.ServiceName != "broker.Broker" {
		t.Fatal("incorrect gRPC service name")
	}
}
