package main

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestPrintMessages(t *testing.T) {
	const first = `{"id":1,"topic":"grades","sender":"teacher","body":"hello"}`
	const second = `{"id":2,"topic":"grades","sender":"Ana","body":"world"}`

	tests := []struct {
		name    string
		input   string
		output  string
		lastID  int64 // zero means no cursor
		wantEOF bool
	}{
		{name: "empty stream", wantEOF: true},
		{
			name: "ordered messages", input: first + "\n" + second,
			output: "[grades] teacher: hello\n[grades] Ana: world\n",
			lastID: 2, wantEOF: true,
		},
		{
			name: "duplicate message", input: first + "\n" + first,
			output: "[grades] teacher: hello\n", lastID: 1,
		},
		{
			name: "malformed next message", input: first + "\n{",
			output: "[grades] teacher: hello\n", lastID: 1,
		},
		{name: "wrong topic", input: `{"id":1,"topic":"news"}`},
		{name: "invalid ID", input: `{"id":0,"topic":"grades"}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			cursor, err := printMessages(strings.NewReader(test.input), &output, "grades", nil)
			if err == nil || (test.wantEOF && !errors.Is(err, io.EOF)) {
				t.Fatalf("unexpected error: %v", err)
			}
			if output.String() != test.output {
				t.Fatalf("output %q, want %q", output.String(), test.output)
			}
			if test.lastID == 0 {
				if cursor != nil {
					t.Fatalf("unexpected cursor: %d", *cursor)
				}
			} else if cursor == nil || *cursor != test.lastID {
				t.Fatalf("cursor %v, want %d", cursor, test.lastID)
			}
		})
	}
}

func TestPrintMessagesRespectsResumeCursor(t *testing.T) {
	cursor := int64(5)
	input := strings.NewReader(`{"id":5,"topic":"grades","sender":"teacher","body":"duplicate"}`)
	var output bytes.Buffer
	last, err := printMessages(input, &output, "grades", &cursor)
	if err == nil || last == nil || *last != cursor || output.Len() != 0 {
		t.Fatalf("replayed an already displayed message: cursor=%v, error=%v, output=%q", last, err, output.String())
	}
}

type failedOutput struct{}

func (failedOutput) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }

func TestPrintMessagesDoesNotAdvanceOnOutputFailure(t *testing.T) {
	cursor := int64(5)
	input := strings.NewReader(`{"id":6,"topic":"grades","sender":"teacher","body":"hello"}`)
	last, err := printMessages(input, failedOutput{}, "grades", &cursor)
	if !errors.Is(err, io.ErrClosedPipe) || last == nil || *last != cursor {
		t.Fatalf("advanced after failed output: cursor=%v, error=%v", last, err)
	}
}
