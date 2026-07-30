package tests

import (
	"net"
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
