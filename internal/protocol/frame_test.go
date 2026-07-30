package protocol

import (
	"bufio"
	"bytes"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	var output bytes.Buffer
	writer := bufio.NewWriter(&output)
	want := Frame{Type: Publish, TopicID: 7, Flags: 2, Payload: []byte("hello")}
	if err := WriteFrame(writer, want); err != nil {
		t.Fatal(err)
	}
	got, err := ReadFrame(bufio.NewReader(&output))
	if err != nil {
		t.Fatal(err)
	}
	if got.Type != want.Type || got.TopicID != want.TopicID || got.Flags != want.Flags || !bytes.Equal(got.Payload, want.Payload) {
		t.Fatalf("round trip mismatch: %#v", got)
	}
}

func TestDecodePublishRejectsLengthMismatch(t *testing.T) {
	if _, _, err := DecodePublish([]byte{0, 0, 0, 0, 0, 2, 'x'}); err == nil {
		t.Fatal("expected invalid payload error")
	}
}
