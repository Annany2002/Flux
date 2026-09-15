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

func TestEncodeDecodeBatchRoundTrip(t *testing.T) {
	messages := [][]byte{
		[]byte("msg-1"),
		[]byte(""),
		[]byte("msg-3-longer-content-testing-length"),
	}
	encoded, err := EncodeBatch(messages)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeBatch(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded) != len(messages) {
		t.Fatalf("expected %d messages, got %d", len(messages), len(decoded))
	}
	for i := range messages {
		if !bytes.Equal(decoded[i], messages[i]) {
			t.Fatalf("message %d mismatch: got %q, want %q", i, decoded[i], messages[i])
		}
	}

	if _, err := EncodeBatch(nil); err == nil {
		t.Fatal("expected error encoding empty batch")
	}
	if _, err := DecodeBatch([]byte{0, 0}); err == nil {
		t.Fatal("expected error decoding empty batch")
	}
}

func TestPublishBatchPayloadRoundTrip(t *testing.T) {
	data := []byte("batch-bytes")
	payload := PublishBatchPayload(3, 25, data)
	part, count, decodedData, err := DecodePublishBatch(payload)
	if err != nil {
		t.Fatal(err)
	}
	if part != 3 || count != 25 || !bytes.Equal(decodedData, data) {
		t.Fatalf("unexpected batch decode: part=%d count=%d data=%s", part, count, decodedData)
	}

	idempPayload, err := PublishBatchIdempotentPayload(3, "prod-batch", 999, 15, data)
	if err != nil {
		t.Fatal(err)
	}
	part, prodID, seq, count, decodedData, err := DecodePublishBatchIdempotent(idempPayload)
	if err != nil {
		t.Fatal(err)
	}
	if part != 3 || prodID != "prod-batch" || seq != 999 || count != 15 || !bytes.Equal(decodedData, data) {
		t.Fatalf("unexpected idempotent batch decode: part=%d prod=%s seq=%d count=%d data=%s", part, prodID, seq, count, decodedData)
	}
}

func TestRecordsPayloadWithFlagsRoundTrip(t *testing.T) {
	records := []Record{
		{Offset: 10, Flags: 0, Data: []byte("uncompressed")},
		{Offset: 11, Flags: FlagCompressed, Data: []byte("compressed-bytes")},
		{Offset: 12, Flags: FlagCompressed | FlagBatch, Data: []byte("batch-bytes")},
	}
	payload := RecordsPayload(10, records)
	fromOffset, decoded, err := DecodeRecords(payload)
	if err != nil {
		t.Fatal(err)
	}
	if fromOffset != 10 {
		t.Fatalf("expected fromOffset 10, got %d", fromOffset)
	}
	if len(decoded) != len(records) {
		t.Fatalf("expected %d records, got %d", len(records), len(decoded))
	}
	for i, r := range records {
		if decoded[i].Offset != r.Offset || decoded[i].Flags != r.Flags || !bytes.Equal(decoded[i].Data, r.Data) {
			t.Fatalf("record %d mismatch: got %#v, want %#v", i, decoded[i], r)
		}
	}
}
