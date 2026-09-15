package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Start selects the initial offset for a consumer with no committed position.
type Start uint8

const (
	Earliest Start = iota
	Latest
)

// Record is one partition-log entry delivered to a consumer.
type Record struct {
	Offset uint64
	Flags  uint8
	Data   []byte
}

// PublishPayload encodes the partition and message bytes for a PUBLISH frame.
func PublishPayload(partition uint16, data []byte) []byte {
	p := make([]byte, 6+len(data))
	binary.BigEndian.PutUint16(p, partition)
	binary.BigEndian.PutUint32(p[2:6], uint32(len(data)))
	copy(p[6:], data)
	return p
}

// DecodePublish validates and decodes a PUBLISH payload.
func DecodePublish(p []byte) (uint16, []byte, error) {
	if len(p) < 6 {
		return 0, nil, errors.New("publish payload is too short")
	}
	n := binary.BigEndian.Uint32(p[2:6])
	if int(n) != len(p)-6 {
		return 0, nil, errors.New("publish payload length mismatch")
	}
	return binary.BigEndian.Uint16(p[:2]), p[6:], nil
}

// PublishIdempotentPayload encodes partition, producer ID, sequence number, and data.
func PublishIdempotentPayload(partition uint16, producerID string, seqNum uint64, data []byte) ([]byte, error) {
	if len(producerID) == 0 || len(producerID) > MaxConsumerBytes {
		return nil, errors.New("producer ID must be 1-128 bytes")
	}
	p := make([]byte, 16+len(producerID)+len(data))
	binary.BigEndian.PutUint16(p[:2], partition)
	binary.BigEndian.PutUint16(p[2:4], uint16(len(producerID)))
	copy(p[4:4+len(producerID)], producerID)
	binary.BigEndian.PutUint64(p[4+len(producerID):12+len(producerID)], seqNum)
	binary.BigEndian.PutUint32(p[12+len(producerID):16+len(producerID)], uint32(len(data)))
	copy(p[16+len(producerID):], data)
	return p, nil
}

// DecodePublishIdempotent validates and decodes an idempotent PUBLISH payload.
func DecodePublishIdempotent(p []byte) (uint16, string, uint64, []byte, error) {
	if len(p) < 16 {
		return 0, "", 0, nil, errors.New("idempotent publish payload is too short")
	}
	partition := binary.BigEndian.Uint16(p[:2])
	idLen := int(binary.BigEndian.Uint16(p[2:4]))
	if idLen == 0 || idLen > MaxConsumerBytes || len(p) < 16+idLen {
		return 0, "", 0, nil, errors.New("invalid producer ID length")
	}
	producerID := string(p[4 : 4+idLen])
	seqNum := binary.BigEndian.Uint64(p[4+idLen : 12+idLen])
	dataLen := int(binary.BigEndian.Uint32(p[12+idLen : 16+idLen]))
	if dataLen != len(p)-(16+idLen) {
		return 0, "", 0, nil, errors.New("idempotent publish payload length mismatch")
	}
	return partition, producerID, seqNum, p[16+idLen:], nil
}

// EncodeBatch serializes an ordered slice of raw message payloads into a single batch byte slice.
func EncodeBatch(records [][]byte) ([]byte, error) {
	if len(records) == 0 {
		return nil, errors.New("batch cannot be empty")
	}
	if len(records) > 65535 {
		return nil, errors.New("batch exceeds maximum record count")
	}
	totalLen := 2
	for _, r := range records {
		totalLen += 4 + len(r)
	}
	if totalLen > MaxFrameSize {
		return nil, errors.New("encoded batch exceeds maximum frame size")
	}
	p := make([]byte, totalLen)
	binary.BigEndian.PutUint16(p[:2], uint16(len(records)))
	idx := 2
	for _, r := range records {
		binary.BigEndian.PutUint32(p[idx:idx+4], uint32(len(r)))
		idx += 4
		copy(p[idx:idx+len(r)], r)
		idx += len(r)
	}
	return p, nil
}

// DecodeBatch parses a batch byte slice into individual message payloads.
func DecodeBatch(p []byte) ([][]byte, error) {
	if len(p) < 2 {
		return nil, errors.New("batch payload is too short")
	}
	count := int(binary.BigEndian.Uint16(p[:2]))
	if count == 0 {
		return nil, errors.New("empty batch")
	}
	p = p[2:]
	records := make([][]byte, 0, count)
	for range count {
		if len(p) < 4 {
			return nil, errors.New("truncated batch record header")
		}
		n := int(binary.BigEndian.Uint32(p[:4]))
		p = p[4:]
		if n > len(p) {
			return nil, errors.New("batch record length mismatch")
		}
		records = append(records, append([]byte(nil), p[:n]...))
		p = p[n:]
	}
	if len(p) != 0 {
		return nil, errors.New("trailing batch bytes")
	}
	return records, nil
}

// PublishBatchPayload encodes partition, batch count, and batch data for a PUBLISH frame with FlagBatch.
func PublishBatchPayload(partition uint16, count uint32, data []byte) []byte {
	p := make([]byte, 10+len(data))
	binary.BigEndian.PutUint16(p[:2], partition)
	binary.BigEndian.PutUint32(p[2:6], count)
	binary.BigEndian.PutUint32(p[6:10], uint32(len(data)))
	copy(p[10:], data)
	return p
}

// DecodePublishBatch validates and decodes a batch PUBLISH payload.
func DecodePublishBatch(p []byte) (uint16, uint32, []byte, error) {
	if len(p) < 10 {
		return 0, 0, nil, errors.New("batch publish payload is too short")
	}
	partition := binary.BigEndian.Uint16(p[:2])
	count := binary.BigEndian.Uint32(p[2:6])
	if count == 0 {
		return 0, 0, nil, errors.New("batch count must be greater than zero")
	}
	n := binary.BigEndian.Uint32(p[6:10])
	if int(n) != len(p)-10 {
		return 0, 0, nil, errors.New("batch publish payload length mismatch")
	}
	return partition, count, p[10:], nil
}

// PublishBatchIdempotentPayload encodes partition, producer ID, seqNum, batch count, and batch data.
func PublishBatchIdempotentPayload(partition uint16, producerID string, seqNum uint64, count uint32, data []byte) ([]byte, error) {
	if len(producerID) == 0 || len(producerID) > MaxConsumerBytes {
		return nil, errors.New("producer ID must be 1-128 bytes")
	}
	p := make([]byte, 20+len(producerID)+len(data))
	binary.BigEndian.PutUint16(p[:2], partition)
	binary.BigEndian.PutUint16(p[2:4], uint16(len(producerID)))
	copy(p[4:4+len(producerID)], producerID)
	offset := 4 + len(producerID)
	binary.BigEndian.PutUint64(p[offset:offset+8], seqNum)
	offset += 8
	binary.BigEndian.PutUint32(p[offset:offset+4], count)
	offset += 4
	binary.BigEndian.PutUint32(p[offset:offset+4], uint32(len(data)))
	offset += 4
	copy(p[offset:], data)
	return p, nil
}

// DecodePublishBatchIdempotent validates and decodes an idempotent batch PUBLISH payload.
func DecodePublishBatchIdempotent(p []byte) (uint16, string, uint64, uint32, []byte, error) {
	if len(p) < 20 {
		return 0, "", 0, 0, nil, errors.New("idempotent batch publish payload is too short")
	}
	partition := binary.BigEndian.Uint16(p[:2])
	idLen := int(binary.BigEndian.Uint16(p[2:4]))
	if idLen == 0 || idLen > MaxConsumerBytes || len(p) < 20+idLen {
		return 0, "", 0, 0, nil, errors.New("invalid producer ID length")
	}
	producerID := string(p[4 : 4+idLen])
	offset := 4 + idLen
	seqNum := binary.BigEndian.Uint64(p[offset : offset+8])
	offset += 8
	count := binary.BigEndian.Uint32(p[offset : offset+4])
	offset += 4
	if count == 0 {
		return 0, "", 0, 0, nil, errors.New("batch count must be greater than zero")
	}
	dataLen := int(binary.BigEndian.Uint32(p[offset : offset+4]))
	offset += 4
	if dataLen != len(p)-offset {
		return 0, "", 0, 0, nil, errors.New("idempotent batch publish payload length mismatch")
	}
	return partition, producerID, seqNum, count, p[offset:], nil
}

// OffsetPayload encodes an offset response payload.
func OffsetPayload(offset uint64) []byte {
	p := make([]byte, 8)
	binary.BigEndian.PutUint64(p, offset)
	return p
}

// DecodeOffset validates and decodes an offset response payload.
func DecodeOffset(p []byte) (uint64, error) {
	if len(p) != 8 {
		return 0, errors.New("offset payload length mismatch")
	}
	return binary.BigEndian.Uint64(p), nil
}

// SubscribePayload encodes a named consumer and its initial-position preference.
func SubscribePayload(partition uint16, consumer string, start Start) ([]byte, error) {
	if err := validConsumer(consumer); err != nil {
		return nil, err
	}
	p := consumerPrefix(partition, consumer, 1)
	p[len(p)-1] = byte(start)
	return p, nil
}

// DecodeSubscribe validates and decodes a SUBSCRIBE payload.
func DecodeSubscribe(p []byte) (uint16, string, Start, error) {
	partition, consumer, tail, err := decodeConsumerPrefix(p)
	if err != nil || len(tail) != 1 {
		return 0, "", 0, errors.New("invalid subscribe payload")
	}
	start := Start(tail[0])
	if start != Earliest && start != Latest {
		return 0, "", 0, errors.New("invalid start position")
	}
	return partition, consumer, start, nil
}

// FetchPayload encodes a bounded pull request for a durable consumer.
func FetchPayload(partition uint16, consumer string, maxRecords uint16, maxBytes uint32) ([]byte, error) {
	if err := validConsumer(consumer); err != nil {
		return nil, err
	}
	p := consumerPrefix(partition, consumer, 6)
	binary.BigEndian.PutUint16(p[len(p)-6:len(p)-4], maxRecords)
	binary.BigEndian.PutUint32(p[len(p)-4:], maxBytes)
	return p, nil
}

// DecodeFetch validates and decodes a FETCH payload.
func DecodeFetch(p []byte) (uint16, string, uint16, uint32, error) {
	partition, consumer, tail, err := decodeConsumerPrefix(p)
	if err != nil || len(tail) != 6 {
		return 0, "", 0, 0, errors.New("invalid fetch payload")
	}
	return partition, consumer, binary.BigEndian.Uint16(tail[:2]), binary.BigEndian.Uint32(tail[2:]), nil
}

// AckPayload encodes a contiguous durable-consumer acknowledgement.
func AckPayload(partition uint16, consumer string, offset uint64) ([]byte, error) {
	if err := validConsumer(consumer); err != nil {
		return nil, err
	}
	p := consumerPrefix(partition, consumer, 8)
	binary.BigEndian.PutUint64(p[len(p)-8:], offset)
	return p, nil
}

// DecodeAck validates and decodes an ACK payload.
func DecodeAck(p []byte) (uint16, string, uint64, error) {
	partition, consumer, tail, err := decodeConsumerPrefix(p)
	if err != nil || len(tail) != 8 {
		return 0, "", 0, errors.New("invalid acknowledgement payload")
	}
	return partition, consumer, binary.BigEndian.Uint64(tail), nil
}

// RecordsPayload encodes an ordered batch of delivered records.
func RecordsPayload(fromOffset uint64, records []Record) []byte {
	p := make([]byte, 10)
	binary.BigEndian.PutUint64(p[:8], fromOffset)
	binary.BigEndian.PutUint16(p[8:10], uint16(len(records)))
	for _, record := range records {
		next := make([]byte, 13+len(record.Data))
		binary.BigEndian.PutUint64(next[:8], record.Offset)
		next[8] = record.Flags
		binary.BigEndian.PutUint32(next[9:13], uint32(len(record.Data)))
		copy(next[13:], record.Data)
		p = append(p, next...)
	}
	return p
}

// DecodeRecords validates and decodes a delivered record batch.
func DecodeRecords(p []byte) (uint64, []Record, error) {
	if len(p) < 10 {
		return 0, nil, errors.New("records payload is too short")
	}
	fromOffset := binary.BigEndian.Uint64(p[:8])
	count := int(binary.BigEndian.Uint16(p[8:10]))
	p = p[10:]
	records := make([]Record, 0, count)
	for range count {
		if len(p) < 13 {
			return 0, nil, errors.New("truncated record")
		}
		offset := binary.BigEndian.Uint64(p[:8])
		flags := p[8]
		n := int(binary.BigEndian.Uint32(p[9:13]))
		if n > len(p)-13 {
			return 0, nil, errors.New("record length mismatch")
		}
		records = append(records, Record{
			Offset: offset,
			Flags:  flags,
			Data:   append([]byte(nil), p[13:13+n]...),
		})
		p = p[13+n:]
	}
	if len(p) != 0 {
		return 0, nil, errors.New("trailing record bytes")
	}
	return fromOffset, records, nil
}

// ErrorPayload encodes a broker error message.
func ErrorPayload(message string) []byte { return []byte(message) }

// DecodeError converts a broker error payload into a Go error.
func DecodeError(p []byte) error { return fmt.Errorf("broker: %s", string(p)) }

func consumerPrefix(partition uint16, consumer string, tail int) []byte {
	p := make([]byte, 4+len(consumer)+tail)
	binary.BigEndian.PutUint16(p, partition)
	binary.BigEndian.PutUint16(p[2:4], uint16(len(consumer)))
	copy(p[4:], consumer)
	return p
}

func decodeConsumerPrefix(p []byte) (uint16, string, []byte, error) {
	if len(p) < 4 {
		return 0, "", nil, errors.New("consumer payload is too short")
	}
	n := int(binary.BigEndian.Uint16(p[2:4]))
	if n == 0 || n > MaxConsumerBytes || len(p) < 4+n {
		return 0, "", nil, errors.New("invalid consumer name")
	}
	return binary.BigEndian.Uint16(p[:2]), string(p[4 : 4+n]), p[4+n:], nil
}

func validConsumer(consumer string) error {
	if len(consumer) == 0 || len(consumer) > MaxConsumerBytes {
		return errors.New("consumer name must be 1-128 bytes")
	}
	return nil
}

// SeekTarget specifies how a SEEK frame should reposition consumer offsets.
type SeekTarget uint8

const (
	SeekEarliest SeekTarget = iota
	SeekLatest
	SeekOffset
)

// SeekPayload encodes a consumer seek request payload.
func SeekPayload(partition uint16, consumer string, target SeekTarget, offset uint64) ([]byte, error) {
	if err := validConsumer(consumer); err != nil {
		return nil, err
	}
	p := consumerPrefix(partition, consumer, 9)
	tail := p[len(p)-9:]
	tail[0] = byte(target)
	binary.BigEndian.PutUint64(tail[1:], offset)
	return p, nil
}

// DecodeSeek validates and decodes a SEEK payload.
func DecodeSeek(p []byte) (uint16, string, SeekTarget, uint64, error) {
	partition, consumer, tail, err := decodeConsumerPrefix(p)
	if err != nil || len(tail) != 9 {
		return 0, "", 0, 0, errors.New("invalid seek payload")
	}
	target := SeekTarget(tail[0])
	if target != SeekEarliest && target != SeekLatest && target != SeekOffset {
		return 0, "", 0, 0, errors.New("invalid seek target")
	}
	return partition, consumer, target, binary.BigEndian.Uint64(tail[1:]), nil
}

// CommittedPayload encodes a consumer committed offset query payload.
func CommittedPayload(partition uint16, consumer string) ([]byte, error) {
	if err := validConsumer(consumer); err != nil {
		return nil, err
	}
	return consumerPrefix(partition, consumer, 0), nil
}

// DecodeCommitted validates and decodes a COMMITTED payload.
func DecodeCommitted(p []byte) (uint16, string, error) {
	partition, consumer, tail, err := decodeConsumerPrefix(p)
	if err != nil || len(tail) != 0 {
		return 0, "", errors.New("invalid committed query payload")
	}
	return partition, consumer, nil
}

// CommittedOffsetPayload encodes a COMMITTED_OFFSET response payload.
func CommittedOffsetPayload(exists bool, offset uint64) []byte {
	p := make([]byte, 9)
	if exists {
		p[0] = 1
	}
	binary.BigEndian.PutUint64(p[1:], offset)
	return p
}

// DecodeCommittedOffset validates and decodes a COMMITTED_OFFSET payload.
func DecodeCommittedOffset(p []byte) (bool, uint64, error) {
	if len(p) != 9 {
		return false, 0, errors.New("committed offset payload length mismatch")
	}
	return p[0] == 1, binary.BigEndian.Uint64(p[1:]), nil
}
