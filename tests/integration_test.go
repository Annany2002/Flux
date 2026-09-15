package tests

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Annany2002/flux/client"
	"github.com/Annany2002/flux/internal/broker"
	"github.com/Annany2002/flux/internal/protocol"
)

func TestLoadConfigParsesDurations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "flux.json")
	contents := `{"data_dir":"/tmp/flux","segment_bytes":1024,"index_every":1,"sync_interval":"10ms","retention_age":"1h","retention_bytes":1024,"max_connections":1,"topics":[{"id":1,"name":"events","partitions":1}]}`
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	config, err := broker.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if config.SyncInterval != 10*time.Millisecond || config.RetentionAge != time.Hour {
		t.Fatalf("unexpected config durations: %#v", config)
	}
}

func TestDurableFetchAndReplay(t *testing.T) {
	address, closeBroker := startBroker(t)
	defer closeBroker()
	producer, err := client.Dial(address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for _, message := range []string{"first", "second"} {
		if _, err := producer.Publish(1, 0, []byte(message)); err != nil {
			t.Fatal(err)
		}
	}
	producer.Close()
	consumer, err := client.Dial(address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	subscription, err := consumer.Subscribe(1, 0, "audit", protocol.Earliest)
	if err != nil {
		t.Fatal(err)
	}
	records, err := consumer.Fetch(subscription, 10, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 || string(records[0].Data) != "first" {
		t.Fatalf("unexpected records: %#v", records)
	}
	if err := consumer.Ack(subscription, records[0].Offset); err != nil {
		t.Fatal(err)
	}
	consumer.Close()
	consumer, err = client.Dial(address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	subscription, err = consumer.Subscribe(1, 0, "audit", protocol.Latest)
	if err != nil {
		t.Fatal(err)
	}
	records, err = consumer.Fetch(subscription, 10, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 || records[0].Offset != 1 || string(records[0].Data) != "second" {
		t.Fatalf("expected redelivery of second record, got %#v", records)
	}
}

func TestLatestFetchReceivesMessagesPublishedAfterSubscribe(t *testing.T) {
	address, closeBroker := startBroker(t)
	defer closeBroker()
	consumer, err := client.Dial(address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	subscription, err := consumer.Subscribe(1, 0, "tail", protocol.Latest)
	if err != nil {
		t.Fatal(err)
	}
	records, err := consumer.Fetch(subscription, 10, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 0 {
		t.Fatalf("expected no records before publish, got %#v", records)
	}
	producer, err := client.Dial(address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if _, err := producer.Publish(1, 0, []byte("streamed")); err != nil {
		t.Fatal(err)
	}
	records, err = consumer.Fetch(subscription, 10, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 || records[0].Offset != 0 || string(records[0].Data) != "streamed" {
		t.Fatalf("expected streamed record, got %#v", records)
	}
}

func TestConsumerBehindRetentionReturnsError(t *testing.T) {
	dataDir := t.TempDir()
	instance, err := broker.New(broker.Config{
		DataDir:        dataDir,
		SegmentBytes:   1024,
		IndexEvery:     1,
		SyncInterval:   time.Millisecond,
		RetentionAge:   time.Millisecond,
		RetentionBytes: 1024,
		MaxConnections: 16,
		Topics:         []broker.TopicConfig{{ID: 1, Name: "events", Partitions: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = instance.Serve(listener) }()
	defer func() {
		listener.Close()
		instance.Close()
	}()

	producer, err := client.Dial(listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	payload := make([]byte, 200)
	for i := range payload {
		payload[i] = 'a'
	}

	// Publish initial message and have consumer ACK offset 0
	if _, err := producer.Publish(1, 0, payload); err != nil {
		t.Fatal(err)
	}

	consumer, err := client.Dial(listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	sub, err := consumer.Subscribe(1, 0, "lagging_consumer", protocol.Earliest)
	if err != nil {
		t.Fatal(err)
	}
	records, err := consumer.Fetch(sub, 10, 1024)
	if err != nil || len(records) == 0 {
		t.Fatalf("expected initial record, got records=%#v err=%v", records, err)
	}
	if err := consumer.Ack(sub, records[0].Offset); err != nil {
		t.Fatal(err)
	}

	// Publish enough data to force multiple segment rolls and retention pruning of early offsets
	for i := 0; i < 25; i++ {
		if _, err := producer.Publish(1, 0, payload); err != nil {
			t.Fatal(err)
		}
	}

	// Fetching next offset for consumer whose committed position was pruned by retention should fail
	_, err = consumer.Fetch(sub, 10, 1024)
	if err == nil {
		t.Fatal("expected error when consumer offset is no longer retained")
	}
}

func TestGracefulShutdownFlushesPendingSync(t *testing.T) {
	dataDir := t.TempDir()
	config := broker.Config{
		DataDir:        dataDir,
		SegmentBytes:   1024,
		IndexEvery:     1,
		SyncInterval:   30 * time.Second, // Long sync interval; shutdown must trigger flush
		MaxConnections: 16,
		Topics:         []broker.TopicConfig{{ID: 1, Name: "events", Partitions: 1}},
	}

	instance, err := broker.New(config)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = instance.Serve(listener) }()

	producer, err := client.Dial(listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	publishErr := make(chan error, 1)
	go func() {
		_, err := producer.Publish(1, 0, []byte("unflushed_data"))
		publishErr <- err
	}()

	// Give publish request time to enter partition pending queue
	time.Sleep(20 * time.Millisecond)

	// Shutdown broker, triggering partition flush before exit
	listener.Close()
	if err := instance.Close(); err != nil {
		t.Fatal(err)
	}

	if err := <-publishErr; err != nil {
		t.Fatalf("expected publish to succeed during graceful shutdown flush, got %v", err)
	}
	producer.Close()

	// Reopen broker and verify persisted data
	reopened, err := broker.New(config)
	if err != nil {
		t.Fatal(err)
	}
	reopenedListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = reopened.Serve(reopenedListener) }()
	defer func() {
		reopenedListener.Close()
		reopened.Close()
	}()

	consumer, err := client.Dial(reopenedListener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	sub, err := consumer.Subscribe(1, 0, "verifier", protocol.Earliest)
	if err != nil {
		t.Fatal(err)
	}
	records, err := consumer.Fetch(sub, 10, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 || string(records[0].Data) != "unflushed_data" {
		t.Fatalf("expected unflushed_data after restart, got %#v", records)
	}
}

func TestBrokerMetricsEndpoint(t *testing.T) {
	dataDir := t.TempDir()
	instance, err := broker.New(broker.Config{
		DataDir:        dataDir,
		SegmentBytes:   1024,
		IndexEvery:     1,
		SyncInterval:   time.Millisecond,
		MaxConnections: 16,
		Topics:         []broker.TopicConfig{{ID: 1, Name: "events", Partitions: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	tcpListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = instance.Serve(tcpListener) }()
	defer func() {
		tcpListener.Close()
		instance.Close()
	}()

	metricsListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer metricsListener.Close()
	httpServer := &http.Server{Handler: instance.MetricsHandler()}
	go func() { _ = httpServer.Serve(metricsListener) }()
	defer httpServer.Close()

	// Publish and consume message to update counters
	producer, err := client.Dial(tcpListener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := producer.Publish(1, 0, []byte("metric_payload")); err != nil {
		t.Fatal(err)
	}
	producer.Close()

	resp, err := http.Get("http://" + metricsListener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}

	var stats broker.StatsSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}

	if stats.TotalPublished != 1 || stats.TotalBytesPublished != uint64(len("metric_payload")) {
		t.Fatalf("unexpected stats: %#v", stats)
	}
}

func TestConsumerCommittedQuery(t *testing.T) {
	address, closeBroker := startBroker(t)
	defer closeBroker()

	c, err := client.Dial(address, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// Query uncommitted consumer
	_, exists, err := c.Committed(1, 0, "unknown_consumer")
	if err != nil {
		t.Fatal(err)
	}
	if exists {
		t.Fatal("expected exists=false for new consumer")
	}

	// Publish, subscribe, fetch, and ack
	if _, err := c.Publish(1, 0, []byte("message1")); err != nil {
		t.Fatal(err)
	}
	sub, err := c.Subscribe(1, 0, "query_consumer", protocol.Earliest)
	if err != nil {
		t.Fatal(err)
	}
	records, err := c.Fetch(sub, 10, 1024)
	if err != nil || len(records) == 0 {
		t.Fatalf("expected record, got %#v err=%v", records, err)
	}
	if err := c.Ack(sub, records[0].Offset); err != nil {
		t.Fatal(err)
	}

	// Query committed offset
	committedOffset, exists, err := c.Committed(1, 0, "query_consumer")
	if err != nil || !exists {
		t.Fatalf("expected committed offset, exists=%v err=%v", exists, err)
	}
	if committedOffset != records[0].Offset {
		t.Fatalf("expected committed offset %d, got %d", records[0].Offset, committedOffset)
	}
}

func TestConsumerSeekAndRetentionReset(t *testing.T) {
	dataDir := t.TempDir()
	instance, err := broker.New(broker.Config{
		DataDir:        dataDir,
		SegmentBytes:   1024,
		IndexEvery:     1,
		SyncInterval:   time.Millisecond,
		RetentionAge:   time.Millisecond,
		RetentionBytes: 1024,
		MaxConnections: 16,
		Topics:         []broker.TopicConfig{{ID: 1, Name: "events", Partitions: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = instance.Serve(listener) }()
	defer func() {
		listener.Close()
		instance.Close()
	}()

	producer, err := client.Dial(listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	payload := make([]byte, 200)
	for i := range payload {
		payload[i] = 'a'
	}
	if _, err := producer.Publish(1, 0, payload); err != nil {
		t.Fatal(err)
	}

	consumer, err := client.Dial(listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	sub, err := consumer.Subscribe(1, 0, "reset_consumer", protocol.Earliest)
	if err != nil {
		t.Fatal(err)
	}
	records, err := consumer.Fetch(sub, 10, 1024)
	if err != nil || len(records) == 0 {
		t.Fatal(err)
	}
	if err := consumer.Ack(sub, records[0].Offset); err != nil {
		t.Fatal(err)
	}

	// Trigger retention pruning
	for i := 0; i < 25; i++ {
		if _, err := producer.Publish(1, 0, payload); err != nil {
			t.Fatal(err)
		}
	}

	// Consumer gets error due to falling behind retention
	_, err = consumer.Fetch(sub, 10, 1024)
	if err == nil {
		t.Fatal("expected retention error before seek")
	}

	// Retention-safe consumer reset using Seek (SeekEarliest)
	newOffset, err := consumer.Seek(sub, protocol.SeekEarliest, 0)
	if err != nil {
		t.Fatalf("expected SeekEarliest to succeed, got %v", err)
	}
	if newOffset == 0 {
		t.Fatal("expected newOffset to be > 0 after retention pruning")
	}

	// Fetching after Seek returns remaining retained records cleanly
	recordsAfterSeek, err := consumer.Fetch(sub, 10, 1024)
	if err != nil || len(recordsAfterSeek) == 0 {
		t.Fatalf("expected records after seek, got %#v err=%v", recordsAfterSeek, err)
	}
}

func TestIdempotentPublishDeduplication(t *testing.T) {
	address, closeBroker := startBroker(t)
	defer closeBroker()

	p1, err := client.Dial(address, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Initial publish with producer "prod-1" and sequence 1
	offset1, err := p1.PublishIdempotent(1, 0, "prod-1", 1, []byte("first_message"))
	if err != nil {
		t.Fatal(err)
	}

	// 2. Immediate retry publish with identical producer "prod-1" and sequence 1
	offset1Retry, err := p1.PublishIdempotent(1, 0, "prod-1", 1, []byte("first_message"))
	if err != nil {
		t.Fatal(err)
	}
	if offset1 != offset1Retry {
		t.Fatalf("expected duplicate publish to return identical offset %d, got %d", offset1, offset1Retry)
	}

	// 3. Publish next sequence (seq 2) for "prod-1"
	offset2, err := p1.PublishIdempotent(1, 0, "prod-1", 2, []byte("second_message"))
	if err != nil {
		t.Fatal(err)
	}
	if offset2 != offset1+1 {
		t.Fatalf("expected offset %d for seq 2, got %d", offset1+1, offset2)
	}

	// 4. Out-of-order retry: retry old seq 1 AFTER seq 2 has completed
	offset1OutOrder, err := p1.PublishIdempotent(1, 0, "prod-1", 1, []byte("first_message"))
	if err != nil {
		t.Fatal(err)
	}
	if offset1OutOrder != offset1 {
		t.Fatalf("expected out-of-order retry for seq 1 to return original offset %d, got %d", offset1, offset1OutOrder)
	}

	// 5. Multi-producer isolation: "prod-2" publishing seq 1 must get a NEW offset, not deduped against "prod-1"
	offsetProd2, err := p1.PublishIdempotent(1, 0, "prod-2", 1, []byte("prod2_first_message"))
	if err != nil {
		t.Fatal(err)
	}
	if offsetProd2 == offset1 {
		t.Fatalf("producer isolation failed: prod-2 seq 1 received offset %d identical to prod-1", offsetProd2)
	}

	p1.Close()

	// 6. Reconnection retry: new connection, retrying "prod-1" seq 2
	p2, err := client.Dial(address, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Close()

	offset2Reconnect, err := p2.PublishIdempotent(1, 0, "prod-1", 2, []byte("second_message"))
	if err != nil {
		t.Fatal(err)
	}
	if offset2Reconnect != offset2 {
		t.Fatalf("expected reconnect retry to return original offset %d, got %d", offset2, offset2Reconnect)
	}

	// 7. Invalid producer ID validation: empty string producer ID must fail
	if _, err := p2.PublishIdempotent(1, 0, "", 1, []byte("invalid")); err == nil {
		t.Fatal("expected error when publishing with empty producer ID")
	}

	// 8. Verify total record count in partition log equals exactly 3 records ("prod-1" seq 1, "prod-1" seq 2, "prod-2" seq 1)
	sub, err := p2.Subscribe(1, 0, "dedup_verifier", protocol.Earliest)
	if err != nil {
		t.Fatal(err)
	}
	records, err := p2.Fetch(sub, 10, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 {
		t.Fatalf("expected exactly 3 records in partition log, got %d: %#v", len(records), records)
	}
	if string(records[0].Data) != "first_message" || string(records[1].Data) != "second_message" || string(records[2].Data) != "prod2_first_message" {
		t.Fatalf("unexpected record sequence: %#v", records)
	}
}

func TestEndToEndBatchCompression(t *testing.T) {
	// 1. Single record compression & transparent decompression
	t.Run("SingleRecordCompression", func(t *testing.T) {
		address, cleanup := startBroker(t)
		defer cleanup()
		c, err := client.Dial(address, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		data := []byte("hello-compressed-world-with-snappy")
		offset, err := c.PublishCompressed(1, 0, data)
		if err != nil {
			t.Fatal(err)
		}
		if offset != 0 {
			t.Fatalf("expected offset 0, got %d", offset)
		}

		sub, err := c.Subscribe(1, 0, "c1", protocol.Earliest)
		if err != nil {
			t.Fatal(err)
		}
		records, err := c.Fetch(sub, 10, 1024)
		if err != nil {
			t.Fatal(err)
		}
		if len(records) != 1 {
			t.Fatalf("expected 1 record, got %d", len(records))
		}
		if !bytes.Equal(records[0].Data, data) {
			t.Fatalf("data mismatch: got %s, want %s", records[0].Data, data)
		}
	})

	// 2. Batch compression: 50 messages, sequential offsets, unbatched fetch
	t.Run("BatchCompression50Messages", func(t *testing.T) {
		address, cleanup := startBroker(t)
		defer cleanup()
		c, err := client.Dial(address, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		messages := make([][]byte, 50)
		for i := range 50 {
			messages[i] = []byte(fmt.Sprintf(`{"event_id":%d,"action":"login","service":"auth"}`, i))
		}

		baseOffset, err := c.PublishBatchCompressed(1, 0, messages)
		if err != nil {
			t.Fatal(err)
		}
		if baseOffset != 0 {
			t.Fatalf("expected baseOffset 0, got %d", baseOffset)
		}

		sub, err := c.Subscribe(1, 0, "batch-consumer", protocol.Earliest)
		if err != nil {
			t.Fatal(err)
		}
		records, err := c.Fetch(sub, 100, 65536)
		if err != nil {
			t.Fatal(err)
		}
		if len(records) != 50 {
			t.Fatalf("expected 50 unbatched records, got %d", len(records))
		}
		for i := range 50 {
			if records[i].Offset != uint64(i) {
				t.Fatalf("record %d offset mismatch: got %d, want %d", i, records[i].Offset, i)
			}
			if !bytes.Equal(records[i].Data, messages[i]) {
				t.Fatalf("record %d data mismatch: got %s, want %s", i, records[i].Data, messages[i])
			}
		}
	})

	// 3. Mixed partition invariant: uncompressed single, compressed single, uncompressed batch, compressed batch
	t.Run("MixedPartitionSequence", func(t *testing.T) {
		address, cleanup := startBroker(t)
		defer cleanup()
		c, err := client.Dial(address, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		// 1 uncompressed single -> offset 0
		off0, err := c.Publish(1, 0, []byte("single-uncompressed"))
		if err != nil || off0 != 0 {
			t.Fatalf("off0: %d, err: %v", off0, err)
		}
		// 1 compressed single -> offset 1
		off1, err := c.PublishCompressed(1, 0, []byte("single-compressed"))
		if err != nil || off1 != 1 {
			t.Fatalf("off1: %d, err: %v", off1, err)
		}
		// 3 uncompressed batch -> offsets 2, 3, 4
		uncompressedBatch := [][]byte{[]byte("b-uncomp-1"), []byte("b-uncomp-2"), []byte("b-uncomp-3")}
		off2, err := c.PublishBatch(1, 0, uncompressedBatch)
		if err != nil || off2 != 2 {
			t.Fatalf("off2: %d, err: %v", off2, err)
		}
		// 4 compressed batch -> offsets 5, 6, 7, 8
		compressedBatch := [][]byte{[]byte("b-comp-1"), []byte("b-comp-2"), []byte("b-comp-3"), []byte("b-comp-4")}
		off5, err := c.PublishBatchCompressed(1, 0, compressedBatch)
		if err != nil || off5 != 5 {
			t.Fatalf("off5: %d, err: %v", off5, err)
		}

		// Read all 9 records
		sub, err := c.Subscribe(1, 0, "mixed-reader", protocol.Earliest)
		if err != nil {
			t.Fatal(err)
		}
		records, err := c.Fetch(sub, 50, 65536)
		if err != nil {
			t.Fatal(err)
		}
		if len(records) != 9 {
			t.Fatalf("expected 9 records, got %d", len(records))
		}
		expectedStrings := []string{
			"single-uncompressed",
			"single-compressed",
			"b-uncomp-1", "b-uncomp-2", "b-uncomp-3",
			"b-comp-1", "b-comp-2", "b-comp-3", "b-comp-4",
		}
		for i, expected := range expectedStrings {
			if records[i].Offset != uint64(i) {
				t.Fatalf("record %d offset mismatch: got %d, want %d", i, records[i].Offset, i)
			}
			if string(records[i].Data) != expected {
				t.Fatalf("record %d payload mismatch: got %s, want %s", i, records[i].Data, expected)
			}
		}
	})

	// 4. Idempotent compressed retries: duplicate batch returns cached baseOffset
	t.Run("IdempotentBatchCompressedRetries", func(t *testing.T) {
		address, cleanup := startBroker(t)
		defer cleanup()
		c, err := client.Dial(address, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		batch1 := [][]byte{[]byte("idem-1"), []byte("idem-2")}
		base1, err := c.PublishBatchIdempotentCompressed(1, 0, "producer-A", 1, batch1)
		if err != nil || base1 != 0 {
			t.Fatalf("base1: %d, err: %v", base1, err)
		}

		// Retry identical seq 1
		base1Retry, err := c.PublishBatchIdempotentCompressed(1, 0, "producer-A", 1, batch1)
		if err != nil || base1Retry != 0 {
			t.Fatalf("base1Retry: %d, err: %v", base1Retry, err)
		}

		// Next sequence: seq 2
		batch2 := [][]byte{[]byte("idem-3"), []byte("idem-4"), []byte("idem-5")}
		base2, err := c.PublishBatchIdempotentCompressed(1, 0, "producer-A", 2, batch2)
		if err != nil || base2 != 2 {
			t.Fatalf("base2: %d, err: %v", base2, err)
		}

		// Verify partition has exactly 5 messages (offsets 0..4)
		sub, err := c.Subscribe(1, 0, "idem-check", protocol.Earliest)
		if err != nil {
			t.Fatal(err)
		}
		records, err := c.Fetch(sub, 50, 65536)
		if err != nil {
			t.Fatal(err)
		}
		if len(records) != 5 {
			t.Fatalf("expected 5 records without duplication, got %d", len(records))
		}
		for i := range 5 {
			if records[i].Offset != uint64(i) {
				t.Fatalf("record %d offset: got %d, want %d", i, records[i].Offset, i)
			}
		}
	})

	// 5. Seeking inside compressed batches
	t.Run("SeekingInsideCompressedBatch", func(t *testing.T) {
		address, cleanup := startBroker(t)
		defer cleanup()
		c, err := client.Dial(address, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()

		messages := make([][]byte, 10)
		for i := range 10 {
			messages[i] = []byte(fmt.Sprintf("msg-%d", i))
		}
		base, err := c.PublishBatchCompressed(1, 0, messages)
		if err != nil || base != 0 {
			t.Fatalf("base: %d, err: %v", base, err)
		}

		sub, err := c.Subscribe(1, 0, "seeker", protocol.Earliest)
		if err != nil {
			t.Fatal(err)
		}

		// Seek to offset 4 (in the middle of batch 0..9)
		newOffset, err := c.Seek(sub, protocol.SeekOffset, 4)
		if err != nil || newOffset != 4 {
			t.Fatalf("seek newOffset: %d, err: %v", newOffset, err)
		}

		records, err := c.Fetch(sub, 50, 65536)
		if err != nil {
			t.Fatal(err)
		}
		if len(records) != 6 {
			t.Fatalf("expected 6 records (offsets 4..9), got %d: %#v", len(records), records)
		}
		if records[0].Offset != 4 || string(records[0].Data) != "msg-4" {
			t.Fatalf("first record offset: got %d data: %s, want offset 4 msg-4", records[0].Offset, records[0].Data)
		}
		if records[5].Offset != 9 || string(records[5].Data) != "msg-9" {
			t.Fatalf("last record offset: got %d data: %s, want offset 9 msg-9", records[5].Offset, records[5].Data)
		}

		// Ack offset 6, close and reconnect
		if err := c.Ack(sub, 6); err != nil {
			t.Fatal(err)
		}
		c.Close()

		c2, err := client.Dial(address, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer c2.Close()

		sub2, err := c2.Subscribe(1, 0, "seeker", protocol.Earliest)
		if err != nil {
			t.Fatal(err)
		}
		records2, err := c2.Fetch(sub2, 50, 65536)
		if err != nil {
			t.Fatal(err)
		}
		if len(records2) != 3 {
			t.Fatalf("expected 3 records (offsets 7..9), got %d: %#v", len(records2), records2)
		}
		if records2[0].Offset != 7 || records2[2].Offset != 9 {
			t.Fatalf("unexpected resumed offsets: start=%d, end=%d", records2[0].Offset, records2[2].Offset)
		}
	})

	// 6. Compression ratio validation on disk
	t.Run("DiskCompressionRatio", func(t *testing.T) {
		dataDirUncompressed := filepath.Join(t.TempDir(), "uncompressed")
		dataDirCompressed := filepath.Join(t.TempDir(), "compressed")

		repetitiveJSON := []byte(`{"user_id":"usr_999999999","event_name":"page_click_action","timestamp":1700000000,"meta":{"browser":"chrome","os":"macos","ip":"192.168.1.1"}}`)
		messages := make([][]byte, 100)
		for i := range messages {
			messages[i] = repetitiveJSON
		}

		// Uncompressed broker
		inst1, err := broker.New(broker.Config{
			DataDir:        dataDirUncompressed,
			SegmentBytes:   1024 * 1024,
			IndexEvery:     1,
			SyncInterval:   time.Millisecond,
			MaxConnections: 4,
			Topics:         []broker.TopicConfig{{ID: 1, Name: "t1", Partitions: 1}},
		})
		if err != nil {
			t.Fatal(err)
		}
		l1, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = inst1.Serve(l1) }()

		c1, err := client.Dial(l1.Addr().String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_, err = c1.PublishBatch(1, 0, messages)
		if err != nil {
			t.Fatal(err)
		}
		c1.Close()
		l1.Close()
		inst1.Close()

		// Compressed broker
		inst2, err := broker.New(broker.Config{
			DataDir:        dataDirCompressed,
			SegmentBytes:   1024 * 1024,
			IndexEvery:     1,
			SyncInterval:   time.Millisecond,
			MaxConnections: 4,
			Topics:         []broker.TopicConfig{{ID: 1, Name: "t1", Partitions: 1}},
		})
		if err != nil {
			t.Fatal(err)
		}
		l2, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = inst2.Serve(l2) }()

		c2, err := client.Dial(l2.Addr().String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_, err = c2.PublishBatchCompressed(1, 0, messages)
		if err != nil {
			t.Fatal(err)
		}
		c2.Close()
		l2.Close()
		inst2.Close()

		// Check segment sizes
		segUncompressed, err := os.Stat(filepath.Join(dataDirUncompressed, "topics", "1", "0", "00000000000000000000.log"))
		if err != nil {
			t.Fatal(err)
		}
		segCompressed, err := os.Stat(filepath.Join(dataDirCompressed, "topics", "1", "0", "00000000000000000000.log"))
		if err != nil {
			t.Fatal(err)
		}

		uncompressedSize := segUncompressed.Size()
		compressedSize := segCompressed.Size()
		if compressedSize >= uncompressedSize {
			t.Fatalf("expected compressed size (%d) < uncompressed size (%d)", compressedSize, uncompressedSize)
		}
		ratio := float64(uncompressedSize) / float64(compressedSize)
		if ratio < 3.0 {
			t.Fatalf("expected at least 3x compression for repetitive JSON, got ratio %.2fx (uncompressed=%d, compressed=%d)", ratio, uncompressedSize, compressedSize)
		}
	})
}

func startBroker(t *testing.T) (string, func()) {
	t.Helper()
	instance, err := broker.New(broker.Config{DataDir: t.TempDir(), SegmentBytes: 1024, IndexEvery: 1, SyncInterval: time.Millisecond, MaxConnections: 16, Topics: []broker.TopicConfig{{ID: 1, Name: "events", Partitions: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = instance.Serve(listener) }()
	return listener.Addr().String(), func() {
		listener.Close()
		if err := instance.Close(); err != nil {
			t.Error(err)
		}
	}
}
