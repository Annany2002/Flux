package client

import (
	"bufio"
	"errors"
	"fmt"
	"math"
	"net"
	"sync"
	"time"

	"github.com/golang/snappy"

	"github.com/Annany2002/flux/internal/protocol"
)

// Client is a synchronous Flux protocol client. Concurrent callers are serialized per connection.
type Client struct {
	connection net.Conn
	reader     *bufio.Reader
	writer     *bufio.Writer
	mu         sync.Mutex
}

// Subscription identifies one durable consumer on a topic partition.
type Subscription struct {
	TopicID   uint16
	Partition uint16
	Consumer  string
	Next      uint64
}

// Dial establishes a TCP connection to a Flux broker within timeout.
func Dial(address string, timeout time.Duration) (*Client, error) {
	connection, err := net.DialTimeout("tcp", address, timeout)
	if err != nil {
		return nil, err
	}
	return &Client{connection: connection, reader: bufio.NewReader(connection), writer: bufio.NewWriter(connection)}, nil
}

// Publish appends data to a partition and returns its durable offset.
func (c *Client) Publish(topicID, partition uint16, data []byte) (uint64, error) {
	response, err := c.request(protocol.Frame{Type: protocol.Publish, TopicID: topicID, Payload: protocol.PublishPayload(partition, data)}, protocol.Published)
	if err != nil {
		return 0, err
	}
	return protocol.DecodeOffset(response.Payload)
}

// PublishCompressed compresses data using Snappy and appends it to a partition.
func (c *Client) PublishCompressed(topicID, partition uint16, data []byte) (uint64, error) {
	compressed := snappy.Encode(nil, data)
	response, err := c.request(protocol.Frame{
		Type:    protocol.Publish,
		Flags:   protocol.FlagCompressed,
		TopicID: topicID,
		Payload: protocol.PublishPayload(partition, compressed),
	}, protocol.Published)
	if err != nil {
		return 0, err
	}
	return protocol.DecodeOffset(response.Payload)
}

// PublishBatch encodes multiple messages into a batch and appends them to a partition.
func (c *Client) PublishBatch(topicID, partition uint16, messages [][]byte) (uint64, error) {
	if len(messages) == 0 || len(messages) > math.MaxUint16 {
		return 0, errors.New("batch count must be between 1 and 65535")
	}
	batchData, err := protocol.EncodeBatch(messages)
	if err != nil {
		return 0, err
	}
	payload := protocol.PublishBatchPayload(partition, uint32(len(messages)), batchData)
	response, err := c.request(protocol.Frame{
		Type:    protocol.Publish,
		Flags:   protocol.FlagBatch,
		TopicID: topicID,
		Payload: payload,
	}, protocol.Published)
	if err != nil {
		return 0, err
	}
	return protocol.DecodeOffset(response.Payload)
}

// PublishBatchCompressed encodes multiple messages, compresses the batch with Snappy, and appends them to a partition.
func (c *Client) PublishBatchCompressed(topicID, partition uint16, messages [][]byte) (uint64, error) {
	if len(messages) == 0 || len(messages) > math.MaxUint16 {
		return 0, errors.New("batch count must be between 1 and 65535")
	}
	batchData, err := protocol.EncodeBatch(messages)
	if err != nil {
		return 0, err
	}
	compressed := snappy.Encode(nil, batchData)
	payload := protocol.PublishBatchPayload(partition, uint32(len(messages)), compressed)
	response, err := c.request(protocol.Frame{
		Type:    protocol.Publish,
		Flags:   protocol.FlagBatch | protocol.FlagCompressed,
		TopicID: topicID,
		Payload: payload,
	}, protocol.Published)
	if err != nil {
		return 0, err
	}
	return protocol.DecodeOffset(response.Payload)
}

// PublishIdempotent appends data with sequence metadata to prevent duplicate appends on network retries.
func (c *Client) PublishIdempotent(topicID, partition uint16, producerID string, seqNum uint64, data []byte) (uint64, error) {
	payload, err := protocol.PublishIdempotentPayload(partition, producerID, seqNum, data)
	if err != nil {
		return 0, err
	}
	response, err := c.request(protocol.Frame{
		Type:    protocol.Publish,
		TopicID: topicID,
		Flags:   protocol.FlagIdempotent,
		Payload: payload,
	}, protocol.Published)
	if err != nil {
		return 0, err
	}
	return protocol.DecodeOffset(response.Payload)
}

// PublishIdempotentCompressed appends Snappy-compressed data with sequence metadata to prevent duplicate appends.
func (c *Client) PublishIdempotentCompressed(topicID, partition uint16, producerID string, seqNum uint64, data []byte) (uint64, error) {
	compressed := snappy.Encode(nil, data)
	payload, err := protocol.PublishIdempotentPayload(partition, producerID, seqNum, compressed)
	if err != nil {
		return 0, err
	}
	response, err := c.request(protocol.Frame{
		Type:    protocol.Publish,
		TopicID: topicID,
		Flags:   protocol.FlagIdempotent | protocol.FlagCompressed,
		Payload: payload,
	}, protocol.Published)
	if err != nil {
		return 0, err
	}
	return protocol.DecodeOffset(response.Payload)
}

// PublishBatchIdempotent appends a batch of messages with sequence metadata to prevent duplicate appends.
func (c *Client) PublishBatchIdempotent(topicID, partition uint16, producerID string, seqNum uint64, messages [][]byte) (uint64, error) {
	if len(messages) == 0 || len(messages) > math.MaxUint16 {
		return 0, errors.New("batch count must be between 1 and 65535")
	}
	batchData, err := protocol.EncodeBatch(messages)
	if err != nil {
		return 0, err
	}
	payload, err := protocol.PublishBatchIdempotentPayload(partition, producerID, seqNum, uint32(len(messages)), batchData)
	if err != nil {
		return 0, err
	}
	response, err := c.request(protocol.Frame{
		Type:    protocol.Publish,
		TopicID: topicID,
		Flags:   protocol.FlagBatch | protocol.FlagIdempotent,
		Payload: payload,
	}, protocol.Published)
	if err != nil {
		return 0, err
	}
	return protocol.DecodeOffset(response.Payload)
}

// PublishBatchIdempotentCompressed encodes and compresses a batch with sequence metadata to prevent duplicate appends.
func (c *Client) PublishBatchIdempotentCompressed(topicID, partition uint16, producerID string, seqNum uint64, messages [][]byte) (uint64, error) {
	if len(messages) == 0 || len(messages) > math.MaxUint16 {
		return 0, errors.New("batch count must be between 1 and 65535")
	}
	batchData, err := protocol.EncodeBatch(messages)
	if err != nil {
		return 0, err
	}
	compressed := snappy.Encode(nil, batchData)
	payload, err := protocol.PublishBatchIdempotentPayload(partition, producerID, seqNum, uint32(len(messages)), compressed)
	if err != nil {
		return 0, err
	}
	response, err := c.request(protocol.Frame{
		Type:    protocol.Publish,
		TopicID: topicID,
		Flags:   protocol.FlagBatch | protocol.FlagIdempotent | protocol.FlagCompressed,
		Payload: payload,
	}, protocol.Published)
	if err != nil {
		return 0, err
	}
	return protocol.DecodeOffset(response.Payload)
}

// Subscribe establishes consumer state for later Fetch and Ack calls on this connection.
func (c *Client) Subscribe(topicID, partition uint16, consumer string, start protocol.Start) (Subscription, error) {
	payload, err := protocol.SubscribePayload(partition, consumer, start)
	if err != nil {
		return Subscription{}, err
	}
	response, err := c.request(protocol.Frame{Type: protocol.Subscribe, TopicID: topicID, Payload: payload}, protocol.Subscribed)
	if err != nil {
		return Subscription{}, err
	}
	next, err := protocol.DecodeOffset(response.Payload)
	if err != nil {
		return Subscription{}, err
	}
	return Subscription{TopicID: topicID, Partition: partition, Consumer: consumer, Next: next}, nil
}

// Fetch returns the next uncommitted records, bounded by record count and payload bytes.
// Batches are transparently unbatched and compressed records decompressed.
func (c *Client) Fetch(subscription Subscription, maxRecords uint16, maxBytes uint32) ([]protocol.Record, error) {
	payload, err := protocol.FetchPayload(subscription.Partition, subscription.Consumer, maxRecords, maxBytes)
	if err != nil {
		return nil, err
	}
	response, err := c.request(protocol.Frame{Type: protocol.Fetch, TopicID: subscription.TopicID, Payload: payload}, protocol.Records)
	if err != nil {
		return nil, err
	}
	fromOffset, rawRecords, err := protocol.DecodeRecords(response.Payload)
	if err != nil {
		return nil, err
	}
	var records []protocol.Record
	for _, record := range rawRecords {
		data := record.Data
		if record.Flags&protocol.FlagCompressed != 0 {
			decompressed, err := snappy.Decode(nil, data)
			if err != nil {
				return nil, fmt.Errorf("decompress record at offset %d: %w", record.Offset, err)
			}
			data = decompressed
		}
		if record.Flags&protocol.FlagBatch != 0 {
			messages, err := protocol.DecodeBatch(data)
			if err != nil {
				return nil, fmt.Errorf("decode batch at offset %d: %w", record.Offset, err)
			}
			for i, msg := range messages {
				recOffset := record.Offset + uint64(i)
				if recOffset < fromOffset {
					continue
				}
				records = append(records, protocol.Record{
					Offset: recOffset,
					Flags:  0,
					Data:   msg,
				})
			}
		} else {
			if record.Offset >= fromOffset {
				records = append(records, protocol.Record{
					Offset: record.Offset,
					Flags:  0,
					Data:   data,
				})
			}
		}
	}
	return records, nil
}

// Ack durably commits all records through offset for the subscription.
func (c *Client) Ack(subscription Subscription, offset uint64) error {
	payload, err := protocol.AckPayload(subscription.Partition, subscription.Consumer, offset)
	if err != nil {
		return err
	}
	_, err = c.request(protocol.Frame{Type: protocol.Ack, TopicID: subscription.TopicID, Payload: payload}, protocol.Acked)
	return err
}

// Nack leaves the current durable offset unchanged so records are eligible for replay.
func (c *Client) Nack(subscription Subscription) error {
	_, err := c.request(protocol.Frame{Type: protocol.Nack, TopicID: subscription.TopicID}, protocol.Acked)
	return err
}

// Seek repositions the subscription to target (SeekEarliest, SeekLatest, or SeekOffset with specific offset).
func (c *Client) Seek(subscription Subscription, target protocol.SeekTarget, offset uint64) (uint64, error) {
	payload, err := protocol.SeekPayload(subscription.Partition, subscription.Consumer, target, offset)
	if err != nil {
		return 0, err
	}
	response, err := c.request(protocol.Frame{Type: protocol.Seek, TopicID: subscription.TopicID, Payload: payload}, protocol.Seeked)
	if err != nil {
		return 0, err
	}
	return protocol.DecodeOffset(response.Payload)
}

// Committed queries the most recently acknowledged offset for a consumer.
func (c *Client) Committed(topicID, partition uint16, consumer string) (uint64, bool, error) {
	payload, err := protocol.CommittedPayload(partition, consumer)
	if err != nil {
		return 0, false, err
	}
	response, err := c.request(protocol.Frame{Type: protocol.Committed, TopicID: topicID, Payload: payload}, protocol.CommittedOffset)
	if err != nil {
		return 0, false, err
	}
	exists, offset, err := protocol.DecodeCommittedOffset(response.Payload)
	if err != nil {
		return 0, false, err
	}
	return offset, exists, nil
}

// Close releases the underlying TCP connection.
func (c *Client) Close() error { return c.connection.Close() }

func (c *Client) request(frame protocol.Frame, expected protocol.Type) (protocol.Frame, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.connection.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return protocol.Frame{}, err
	}
	if err := protocol.WriteFrame(c.writer, frame); err != nil {
		return protocol.Frame{}, err
	}
	response, err := protocol.ReadFrame(c.reader)
	if err != nil {
		return protocol.Frame{}, err
	}
	if response.Type == protocol.Error {
		return protocol.Frame{}, protocol.DecodeError(response.Payload)
	}
	if response.Type != expected {
		return protocol.Frame{}, fmt.Errorf("unexpected response type %d", response.Type)
	}
	return response, nil
}
