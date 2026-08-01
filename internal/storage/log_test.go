package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPartitionLogRecoversAndReadsAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	log, err := OpenPartitionLog(dir, LogConfig{SegmentBytes: 30, IndexEvery: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, message := range []string{"one", "two", "three"} {
		if _, err := log.Append([]byte(message)); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	paths, err := filepath.Glob(filepath.Join(dir, "*.log"))
	if err != nil || len(paths) < 2 {
		t.Fatalf("expected multiple segments, paths=%v err=%v", paths, err)
	}
	file, err := os.OpenFile(paths[len(paths)-1], os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{0, 0, 0, 9, 1}); err != nil {
		t.Fatal(err)
	}
	file.Close()
	log, err = OpenPartitionLog(dir, LogConfig{SegmentBytes: 30, IndexEvery: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	records, err := log.ReadFrom(0, 10, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 || string(records[2].Data) != "three" || log.NextOffset() != 3 {
		t.Fatalf("unexpected recovery result: %#v next=%d", records, log.NextOffset())
	}
	if err := log.Retain(time.Nanosecond, 0); err != nil {
		t.Fatal(err)
	}
	if log.EarliestOffset() == 0 {
		t.Fatal("expected retention to remove closed oldest segment")
	}
	_, err = log.ReadFrom(0, 10, 1024)
	if err != ErrOffsetUnavailable {
		t.Fatalf("expected ErrOffsetUnavailable, got %v", err)
	}
}

func TestPartitionLogReadBeyondEnd(t *testing.T) {
	dir := t.TempDir()
	log, err := OpenPartitionLog(dir, LogConfig{SegmentBytes: 1024, IndexEvery: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	_, err = log.ReadFrom(100, 10, 1024)
	if err == nil {
		t.Fatal("expected error reading beyond log end")
	}
}

