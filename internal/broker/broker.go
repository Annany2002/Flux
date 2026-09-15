package broker

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Annany2002/flux/internal/protocol"
	"github.com/Annany2002/flux/internal/storage"
)

// PartitionStats describes current offset bounds for one topic partition.
type PartitionStats struct {
	TopicID        uint16 `json:"topic_id"`
	PartitionID    uint16 `json:"partition_id"`
	EarliestOffset uint64 `json:"earliest_offset"`
	NextOffset     uint64 `json:"next_offset"`
}

// StatsSnapshot captures point-in-time runtime metrics and partition statistics.
type StatsSnapshot struct {
	ActiveConnections   int64            `json:"active_connections"`
	TotalPublished      uint64           `json:"total_published"`
	TotalFetched        uint64           `json:"total_fetched"`
	TotalBytesPublished uint64           `json:"total_bytes_published"`
	TotalBytesFetched   uint64           `json:"total_bytes_fetched"`
	Partitions          []PartitionStats `json:"partitions"`
}

// Broker serves static topics from durable local partition logs.
type Broker struct {
	config              Config
	partitions          map[uint16][]*partition
	consumers           *storage.ConsumerStore
	sem                 chan struct{}
	closeOnce           sync.Once
	closed              chan struct{}
	activeConnections   int64
	totalPublished      uint64
	totalFetched        uint64
	totalBytesPublished uint64
	totalBytesFetched   uint64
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

// Stats computes a snapshot of connection, throughput, and partition stats.
func (b *Broker) Stats() StatsSnapshot {
	stats := StatsSnapshot{
		ActiveConnections:   atomic.LoadInt64(&b.activeConnections),
		TotalPublished:      atomic.LoadUint64(&b.totalPublished),
		TotalFetched:        atomic.LoadUint64(&b.totalFetched),
		TotalBytesPublished: atomic.LoadUint64(&b.totalBytesPublished),
		TotalBytesFetched:   atomic.LoadUint64(&b.totalBytesFetched),
	}
	for topicID, partitions := range b.partitions {
		for partitionID, partition := range partitions {
			earliest, next, err := partition.Bounds()
			if err != nil {
				continue
			}
			stats.Partitions = append(stats.Partitions, PartitionStats{
				TopicID:        topicID,
				PartitionID:    uint16(partitionID),
				EarliestOffset: earliest,
				NextOffset:     next,
			})
		}
	}
	return stats
}

// MetricsHandler returns an http.Handler serving JSON metrics.
func (b *Broker) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(b.Stats())
	})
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
	atomic.AddInt64(&b.activeConnections, 1)
	defer atomic.AddInt64(&b.activeConnections, -1)
	defer connection.Close()
	if tcp, ok := connection.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
		_ = tcp.SetKeepAlive(true)
	}
	reader := bufio.NewReader(connection)
	writer := bufio.NewWriter(connection)
	subscriptions := make(map[storage.ConsumerKey]protocol.Start)
	readOffsets := make(map[storage.ConsumerKey]uint64)
	delivered := make(map[storage.ConsumerKey]uint64)
	for {
		if err := connection.SetReadDeadline(time.Now().Add(60 * time.Second)); err != nil {
			return
		}
		frame, err := protocol.ReadFrame(reader)
		if err != nil {
			return
		}
		response := b.handle(frame, subscriptions, readOffsets, delivered)
		if err := protocol.WriteFrame(writer, response); err != nil {
			return
		}
	}
}

func (b *Broker) handle(frame protocol.Frame, subscriptions map[storage.ConsumerKey]protocol.Start, readOffsets map[storage.ConsumerKey]uint64, delivered map[storage.ConsumerKey]uint64) protocol.Frame {
	switch frame.Type {
	case protocol.Publish:
		var partitionID uint16
		var data []byte
		var offset uint64
		var count uint32 = 1
		var err error
		flags := frame.Flags
		isIdempotent := flags&protocol.FlagIdempotent != 0
		isBatch := flags&protocol.FlagBatch != 0

		if isBatch && isIdempotent {
			var producerID string
			var seqNum uint64
			partitionID, producerID, seqNum, count, data, err = protocol.DecodePublishBatchIdempotent(frame.Payload)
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
			offset, err = partition.PublishIdempotentWithFlags(producerID, seqNum, flags, count, data)
			if err != nil {
				return failure(frame.TopicID, err)
			}
		} else if isBatch {
			partitionID, count, data, err = protocol.DecodePublishBatch(frame.Payload)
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
			offset, err = partition.PublishWithFlags(flags, count, data)
			if err != nil {
				return failure(frame.TopicID, err)
			}
		} else if isIdempotent {
			var producerID string
			var seqNum uint64
			partitionID, producerID, seqNum, data, err = protocol.DecodePublishIdempotent(frame.Payload)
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
			offset, err = partition.PublishIdempotentWithFlags(producerID, seqNum, flags, 1, data)
			if err != nil {
				return failure(frame.TopicID, err)
			}
		} else {
			partitionID, data, err = protocol.DecodePublish(frame.Payload)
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
			offset, err = partition.PublishWithFlags(flags, 1, data)
			if err != nil {
				return failure(frame.TopicID, err)
			}
		}
		atomic.AddUint64(&b.totalPublished, uint64(count))
		atomic.AddUint64(&b.totalBytesPublished, uint64(len(data)))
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
		if start == protocol.Latest {
			readOffsets[key] = offset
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
			offset = readOffsets[key]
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
		bytesFetched := 0
		for i, record := range records {
			result[i] = protocol.Record{Offset: record.Offset, Flags: uint8(record.Flags), Data: record.Data}
			bytesFetched += len(record.Data)
		}
		if len(result) > 0 {
			lastRecord := records[len(records)-1]
			lastOffset := lastRecord.Offset + uint64(lastRecord.Count) - 1
			delivered[key] = lastOffset
			if start == protocol.Latest {
				readOffsets[key] = lastOffset + 1
			}
		}
		atomic.AddUint64(&b.totalFetched, uint64(len(records)))
		atomic.AddUint64(&b.totalBytesFetched, uint64(bytesFetched))
		return protocol.Frame{Type: protocol.Records, TopicID: frame.TopicID, Payload: protocol.RecordsPayload(offset, result)}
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
	case protocol.Seek:
		partitionID, consumer, target, targetOffset, err := protocol.DecodeSeek(frame.Payload)
		if err != nil {
			return failure(frame.TopicID, err)
		}
		partition, err := b.partition(frame.TopicID, partitionID)
		if err != nil {
			return failure(frame.TopicID, err)
		}
		earliest, next, err := partition.Bounds()
		if err != nil {
			return failure(frame.TopicID, err)
		}
		var newOffset uint64
		switch target {
		case protocol.SeekEarliest:
			newOffset = earliest
		case protocol.SeekLatest:
			newOffset = next
		case protocol.SeekOffset:
			if targetOffset < earliest || targetOffset > next {
				return failure(frame.TopicID, fmt.Errorf("target offset %d out of retained bounds [%d, %d]", targetOffset, earliest, next))
			}
			newOffset = targetOffset
		}
		key := storage.ConsumerKey{TopicID: frame.TopicID, Partition: partitionID, Name: consumer}
		if newOffset > 0 {
			if err := b.consumers.SetPosition(key, newOffset-1); err != nil {
				return failure(frame.TopicID, err)
			}
		} else {
			if err := b.consumers.SetPosition(key, 0); err != nil {
				return failure(frame.TopicID, err)
			}
		}
		readOffsets[key] = newOffset
		delete(delivered, key)
		return protocol.Frame{Type: protocol.Seeked, TopicID: frame.TopicID, Payload: protocol.OffsetPayload(newOffset)}
	case protocol.Committed:
		partitionID, consumer, err := protocol.DecodeCommitted(frame.Payload)
		if err != nil {
			return failure(frame.TopicID, err)
		}
		key := storage.ConsumerKey{TopicID: frame.TopicID, Partition: partitionID, Name: consumer}
		offset, exists := b.consumers.Position(key)
		return protocol.Frame{Type: protocol.CommittedOffset, TopicID: frame.TopicID, Payload: protocol.CommittedOffsetPayload(exists, offset)}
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
	slog.Error("protocol error", "topic", topicID, "error", err)
	return protocol.Frame{Type: protocol.Error, TopicID: topicID, Payload: protocol.ErrorPayload(err.Error())}
}
