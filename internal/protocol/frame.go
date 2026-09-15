package protocol

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

const (
	// Version identifies the current Flux wire protocol version.
	Version          = 1
	HeaderSize       = 8
	MaxFrameSize     = 4 << 20
	MaxConsumerBytes = 128

	// FlagIdempotent indicates a PUBLISH frame carries producer sequence metadata for deduplication.
	FlagIdempotent uint8 = 1 << 0
	// FlagCompressed indicates a payload or record is Snappy-compressed.
	FlagCompressed uint8 = 1 << 1
	// FlagBatch indicates a payload represents a batch of records.
	FlagBatch uint8 = 1 << 2
)

// Type identifies the operation carried by a frame.
type Type uint8

const (
	Publish Type = iota + 1
	Published
	Subscribe
	Subscribed
	Fetch
	Records
	Ack
	Acked
	Nack
	Heartbeat
	Error
	Seek
	Seeked
	Committed
	CommittedOffset
)

// Frame is a length-prefixed Flux wire message.
type Frame struct {
	Type    Type
	TopicID uint16
	Flags   uint8
	Payload []byte
}

// ReadFrame decodes one bounded frame from r.
func ReadFrame(r *bufio.Reader) (Frame, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return Frame{}, err
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if length < 4 || length > MaxFrameSize {
		return Frame{}, fmt.Errorf("invalid frame length %d", length)
	}
	body := make([]byte, length)
	if _, err := io.ReadFull(r, body); err != nil {
		return Frame{}, err
	}
	return Frame{Type: Type(body[0]), TopicID: binary.BigEndian.Uint16(body[1:3]), Flags: body[3], Payload: body[4:]}, nil
}

// WriteFrame encodes and flushes one bounded frame to w.
func WriteFrame(w *bufio.Writer, frame Frame) error {
	if len(frame.Payload)+4 > MaxFrameSize {
		return errors.New("frame payload exceeds limit")
	}
	body := make([]byte, len(frame.Payload)+4)
	body[0] = byte(frame.Type)
	binary.BigEndian.PutUint16(body[1:3], frame.TopicID)
	body[3] = frame.Flags
	copy(body[4:], frame.Payload)
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(body)))
	if _, err := w.Write(prefix[:]); err != nil {
		return err
	}
	if _, err := w.Write(body); err != nil {
		return err
	}
	return w.Flush()
}
