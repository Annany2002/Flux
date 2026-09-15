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

func TestPartitionLogAppendBatchAndRecovery(t *testing.T) {
	dir := t.TempDir()
	log, err := OpenPartitionLog(dir, LogConfig{SegmentBytes: 1024, IndexEvery: 1})
	if err != nil {
		t.Fatal(err)
	}

	// Append single record at 0
	off0, err := log.Append([]byte("msg0"))
	if err != nil || off0 != 0 {
		t.Fatalf("expected offset 0, got %d, err %v", off0, err)
	}

	// Append batch of 5 records with flags at base offset 1
	off1, err := log.AppendBatch([]byte("batch-data-5"), 3, 5)
	if err != nil || off1 != 1 {
		t.Fatalf("expected base offset 1, got %d, err %v", off1, err)
	}

	// Next offset should now be 1 + 5 = 6
	if log.NextOffset() != 6 {
		t.Fatalf("expected next offset 6, got %d", log.NextOffset())
	}

	// Append another single record at 6
	off6, err := log.Append([]byte("msg6"))
	if err != nil || off6 != 6 {
		t.Fatalf("expected offset 6, got %d, err %v", off6, err)
	}
	if log.NextOffset() != 7 {
		t.Fatalf("expected next offset 7, got %d", log.NextOffset())
	}

	if err := log.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify crash recovery correctly computed next offset 7
	log, err = OpenPartitionLog(dir, LogConfig{SegmentBytes: 1024, IndexEvery: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()

	if log.NextOffset() != 7 {
		t.Fatalf("expected next offset 7 after recovery, got %d", log.NextOffset())
	}

	records, err := log.ReadFrom(0, 10, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 3 {
		t.Fatalf("expected 3 entries, got %d", len(records))
	}
	if records[1].Offset != 1 || records[1].Count != 5 || records[1].Flags != 3 || string(records[1].Data) != "batch-data-5" {
		t.Fatalf("unexpected batch record: %#v", records[1])
	}
}
