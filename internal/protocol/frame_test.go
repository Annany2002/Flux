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

func TestSeekPayloadRoundTrip(t *testing.T) {
	payload, err := SeekPayload(0, "demo", SeekOffset, 42)
	if err != nil {
		t.Fatal(err)
	}
	part, consumer, target, offset, err := DecodeSeek(payload)
	if err != nil {
		t.Fatal(err)
	}
	if part != 0 || consumer != "demo" || target != SeekOffset || offset != 42 {
		t.Fatalf("unexpected seek decode: part=%d consumer=%s target=%d offset=%d", part, consumer, target, offset)
	}
}

func TestCommittedPayloadRoundTrip(t *testing.T) {
	payload, err := CommittedPayload(0, "demo")
	if err != nil {
		t.Fatal(err)
	}
	part, consumer, err := DecodeCommitted(payload)
	if err != nil {
		t.Fatal(err)
	}
	if part != 0 || consumer != "demo" {
		t.Fatalf("unexpected committed decode: part=%d consumer=%s", part, consumer)
	}

	resPayload := CommittedOffsetPayload(true, 100)
	exists, offset, err := DecodeCommittedOffset(resPayload)
	if err != nil || !exists || offset != 100 {
		t.Fatalf("unexpected committed offset decode: exists=%v offset=%d err=%v", exists, offset, err)
	}
}

func TestPublishIdempotentPayloadRoundTrip(t *testing.T) {
	payload, err := PublishIdempotentPayload(1, "producer-a", 101, []byte("data-123"))
	if err != nil {
		t.Fatal(err)
	}
	part, producerID, seqNum, data, err := DecodePublishIdempotent(payload)
	if err != nil {
		t.Fatal(err)
	}
	if part != 1 || producerID != "producer-a" || seqNum != 101 || string(data) != "data-123" {
		t.Fatalf("unexpected idempotent decode: part=%d producerID=%s seqNum=%d data=%s", part, producerID, seqNum, data)
	}
}
