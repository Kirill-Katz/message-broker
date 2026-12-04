.PHONY: all build test race vet proto check clean

all: build

build:
	go build ./gen/...
	mkdir -p bin
	go build -o bin/broker ./cmd/broker
	go build -o bin/publisher ./cmd/publisher
	go build -o bin/subscriber ./cmd/subscriber
	go build -o bin/grpc-broker ./cmd/grpc-broker
	go build -o bin/grpc-publisher ./cmd/grpc-publisher
	go build -o bin/grpc-subscriber ./cmd/grpc-subscriber

proto:
	sh scripts/generate-proto.sh

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

check: vet race build

clean:
	rm -rf bin .tools
