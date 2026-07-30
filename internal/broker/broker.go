package broker

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Annany2002/flux/internal/protocol"
	"github.com/Annany2002/flux/internal/storage"
)

// Broker serves static topics from durable local partition logs.
type Broker struct {
	config     Config
	partitions map[uint16][]*partition
	consumers  *storage.ConsumerStore
	sem        chan struct{}
	closeOnce  sync.Once
	closed     chan struct{}
}

// New opens all configured topic partitions and restores durable consumer state.
func New(config Config) (*Broker, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(config.DataDir, 0o750); err != nil {
		return nil, err
	}
	consumers, err := storage.OpenConsumerStore(config.DataDir)
	if err != nil {
		return nil, err
	}
	broker := &Broker{config: config, partitions: make(map[uint16][]*partition), consumers: consumers, sem: make(chan struct{}, config.MaxConnections), closed: make(chan struct{})}
	for _, topic := range config.Topics {
		partitions := make([]*partition, topic.Partitions)
		for i := range partitions {
			path := filepath.Join(config.DataDir, "topics", fmt.Sprintf("%d", topic.ID), fmt.Sprintf("%d", i))
			partitionLog, err := storage.OpenPartitionLog(path, storage.LogConfig{SegmentBytes: config.SegmentBytes, IndexEvery: config.IndexEvery})
			if err != nil {
				broker.Close()
				return nil, err
			}
			partitions[i] = newPartition(partitionLog, config.SyncInterval, config.RetentionAge, config.RetentionBytes)
		}
		broker.partitions[topic.ID] = partitions
	}
	return broker, nil
}

// Serve accepts TCP clients until the listener is closed or the broker shuts down.
func (b *Broker) Serve(listener net.Listener) error {
	defer listener.Close()
	for {
		connection, err := listener.Accept()
		if err != nil {
			select {
			case <-b.closed:
				return nil
			default:
			}
			if temporary, ok := err.(interface{ Temporary() bool }); ok && temporary.Temporary() {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			return err
		}
		select {
		case b.sem <- struct{}{}:
			go func() {
				defer func() { <-b.sem }()
				b.serveConnection(connection)
			}()
		default:
			connection.Close()
		}
	}
}

// Close flushes partition writers and closes all durable state.
func (b *Broker) Close() error {
	var first error
	b.closeOnce.Do(func() {
		close(b.closed)
		for _, partitions := range b.partitions {
			for _, partition := range partitions {
				if err := partition.Close(); err != nil && first == nil {
					first = err
				}
			}
		}
		if err := b.consumers.Close(); err != nil && first == nil {
			first = err
		}
	})
	return first
}

func (b *Broker) serveConnection(connection net.Conn) {
	defer connection.Close()
	if tcp, ok := connection.(*net.TCPConn); ok {
		tcp.SetNoDelay(true)
		tcp.SetKeepAlive(true)
	}
	reader := bufio.NewReader(connection)
	writer := bufio.NewWriter(connection)
	subscriptions := make(map[storage.ConsumerKey]protocol.Start)
	delivered := make(map[storage.ConsumerKey]uint64)
	for {
		if err := connection.SetReadDeadline(time.Now().Add(60 * time.Second)); err != nil {
			return
		}
		frame, err := protocol.ReadFrame(reader)
		if err != nil {
			return
		}
		response := b.handle(frame, subscriptions, delivered)
		if err := protocol.WriteFrame(writer, response); err != nil {
			return
		}
	}
}

func (b *Broker) handle(frame protocol.Frame, subscriptions map[storage.ConsumerKey]protocol.Start, delivered map[storage.ConsumerKey]uint64) protocol.Frame {
	switch frame.Type {
	case protocol.Publish:
		partitionID, data, err := protocol.DecodePublish(frame.Payload)
		if err != nil {
			return failure(frame.TopicID, err)
		}
		if len(data) > protocol.MaxFrameSize/2 {
			return failure(frame.TopicID, errors.New("message exceeds maximum fetchable size"))
		}
		partition, err := b.partition(frame.TopicID, partitionID)
		if err != nil {
			return failure(frame.TopicID, err)
		}
		offset, err := partition.Publish(data)
		if err != nil {
			return failure(frame.TopicID, err)
		}
		return protocol.Frame{Type: protocol.Published, TopicID: frame.TopicID, Payload: protocol.OffsetPayload(offset)}
	case protocol.Subscribe:
		partitionID, consumer, start, err := protocol.DecodeSubscribe(frame.Payload)
		if err != nil {
			return failure(frame.TopicID, err)
		}
		partition, err := b.partition(frame.TopicID, partitionID)
		if err != nil {
			return failure(frame.TopicID, err)
		}
		key := storage.ConsumerKey{TopicID: frame.TopicID, Partition: partitionID, Name: consumer}
		subscriptions[key] = start
		offset, exists := b.consumers.Position(key)
		if exists {
			offset++
		} else if start == protocol.Latest {
			_, offset, err = partition.Bounds()
			if err != nil {
				return failure(frame.TopicID, err)
			}
		} else {
			offset, _, err = partition.Bounds()
			if err != nil {
				return failure(frame.TopicID, err)
			}
		}
		return protocol.Frame{Type: protocol.Subscribed, TopicID: frame.TopicID, Payload: protocol.OffsetPayload(offset)}
	case protocol.Fetch:
		partitionID, consumer, maxRecords, maxBytes, err := protocol.DecodeFetch(frame.Payload)
		if err != nil {
			return failure(frame.TopicID, err)
		}
		partition, err := b.partition(frame.TopicID, partitionID)
		if err != nil {
			return failure(frame.TopicID, err)
		}
		key := storage.ConsumerKey{TopicID: frame.TopicID, Partition: partitionID, Name: consumer}
		start, ok := subscriptions[key]
		if !ok {
			return failure(frame.TopicID, errors.New("subscribe before fetching"))
		}
		offset, exists := b.consumers.Position(key)
		if exists {
			offset++
		} else if start == protocol.Latest {
			_, offset, err = partition.Bounds()
			if err != nil {
				return failure(frame.TopicID, err)
			}
		} else {
			offset, _, err = partition.Bounds()
			if err != nil {
				return failure(frame.TopicID, err)
			}
		}
		if maxRecords == 0 || maxRecords > 1000 || maxBytes == 0 || maxBytes > protocol.MaxFrameSize/2 {
			return failure(frame.TopicID, errors.New("fetch bounds are invalid"))
		}
		records, err := partition.ReadFrom(offset, int(maxRecords), int(maxBytes))
		if err != nil {
			return failure(frame.TopicID, err)
		}
		result := make([]protocol.Record, len(records))
		for i, record := range records {
			result[i] = protocol.Record{Offset: record.Offset, Data: record.Data}
		}
		if len(result) > 0 {
			delivered[key] = result[len(result)-1].Offset
		}
		return protocol.Frame{Type: protocol.Records, TopicID: frame.TopicID, Payload: protocol.RecordsPayload(result)}
	case protocol.Ack:
		partitionID, consumer, offset, err := protocol.DecodeAck(frame.Payload)
		if err != nil {
			return failure(frame.TopicID, err)
		}
		key := storage.ConsumerKey{TopicID: frame.TopicID, Partition: partitionID, Name: consumer}
		if _, ok := subscriptions[key]; !ok {
			return failure(frame.TopicID, errors.New("subscribe before acknowledging"))
		}
		high, ok := delivered[key]
		if !ok || offset > high {
			return failure(frame.TopicID, errors.New("offset was not delivered on this connection"))
		}
		if err := b.consumers.Commit(key, offset); err != nil {
			return failure(frame.TopicID, err)
		}
		return protocol.Frame{Type: protocol.Acked, TopicID: frame.TopicID, Payload: protocol.OffsetPayload(offset)}
	case protocol.Nack:
		return protocol.Frame{Type: protocol.Acked, TopicID: frame.TopicID}
	case protocol.Heartbeat:
		return protocol.Frame{Type: protocol.Heartbeat, TopicID: frame.TopicID}
	default:
		return failure(frame.TopicID, errors.New("unsupported frame type"))
	}
}

func (b *Broker) partition(topicID, partitionID uint16) (*partition, error) {
	partitions, ok := b.partitions[topicID]
	if !ok {
		return nil, fmt.Errorf("unknown topic %d", topicID)
	}
	if int(partitionID) >= len(partitions) {
		return nil, fmt.Errorf("unknown partition %d", partitionID)
	}
	return partitions[partitionID], nil
}

func failure(topicID uint16, err error) protocol.Frame {
	log.Printf("event=protocol_error topic=%d error=%q", topicID, err.Error())
	return protocol.Frame{Type: protocol.Error, TopicID: topicID, Payload: protocol.ErrorPayload(err.Error())}
}
