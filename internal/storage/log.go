package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// recordHeaderSize covers the persisted payload length, absolute partition offset, count, and flags.
const recordHeaderSize = 16

// ErrOffsetUnavailable reports that retention removed the requested record.
var ErrOffsetUnavailable = errors.New("requested offset is no longer retained")

// LogConfig controls on-disk segment layout for one partition.
type LogConfig struct {
	SegmentBytes int64
	IndexEvery   uint64
}

// Record is one persisted partition entry.
type Record struct {
	Offset uint64
	Flags  uint16
	Count  uint16
	Data   []byte
}

type segment struct {
	base    uint64
	path    string
	file    *os.File
	index   *os.File
	entries []indexEntry
	size    int64
	last    uint64
	sealed  bool
}

type indexEntry struct {
	offset   uint64
	position int64
}

// PartitionLog owns one append-only partition log. Its caller must serialize operations.
type PartitionLog struct {
	dir        string
	config     LogConfig
	segments   []*segment
	active     *segment
	nextOffset uint64
}

// OpenPartitionLog recovers existing segments and opens the active segment for appends.
func OpenPartitionLog(dir string, config LogConfig) (*PartitionLog, error) {
	if config.SegmentBytes < recordHeaderSize+1 {
		return nil, errors.New("segment size is too small")
	}
	if config.IndexEvery == 0 {
		config.IndexEvery = 64
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	log := &PartitionLog{dir: dir, config: config}
	paths, err := filepath.Glob(filepath.Join(dir, "*.log"))
	if err != nil {
		return nil, err
	}
	sort.Strings(paths)
	for _, path := range paths {
		base, err := segmentBase(path)
		if err != nil {
			return nil, err
		}
		seg, next, err := openRecoveredSegment(path, base, config.IndexEvery)
		if err != nil {
			return nil, err
		}
		log.segments = append(log.segments, seg)
		log.nextOffset = next
	}
	if len(log.segments) == 0 {
		if err := log.newSegment(0); err != nil {
			return nil, err
		}
		return log, nil
	}
	log.active = log.segments[len(log.segments)-1]
	if log.active.size >= config.SegmentBytes {
		log.active.sealed = true
		if err := log.newSegment(log.nextOffset); err != nil {
			return nil, err
		}
	}
	return log, nil
}

// Append writes one record and returns its assigned offset. Call Sync before acknowledging it.
func (l *PartitionLog) Append(data []byte) (uint64, error) {
	return l.AppendBatch(data, 0, 1)
}

// AppendBatch writes a record (single or batch) with explicit flags and record count, returning its base offset.
func (l *PartitionLog) AppendBatch(data []byte, flags uint16, count uint16) (uint64, error) {
	if len(data) == 0 {
		return 0, errors.New("empty messages are not supported")
	}
	if count == 0 {
		return 0, errors.New("batch count must be greater than zero")
	}
	recordSize := int64(recordHeaderSize + len(data))
	if recordSize > l.config.SegmentBytes {
		return 0, errors.New("message exceeds segment size")
	}
	if l.active.size > 0 && l.active.size+recordSize > l.config.SegmentBytes {
		if err := l.active.file.Sync(); err != nil {
			return 0, err
		}
		l.active.sealed = true
		if err := l.newSegment(l.nextOffset); err != nil {
			return 0, err
		}
	}
	offset := l.nextOffset
	position := l.active.size
	var header [recordHeaderSize]byte
	binary.BigEndian.PutUint32(header[:4], uint32(len(data)))
	binary.BigEndian.PutUint64(header[4:12], offset)
	binary.BigEndian.PutUint16(header[12:14], count)
	binary.BigEndian.PutUint16(header[14:16], flags)
	if _, err := l.active.file.Write(header[:]); err != nil {
		return 0, err
	}
	if _, err := l.active.file.Write(data); err != nil {
		return 0, err
	}
	l.active.size += recordSize
	l.active.last = offset + uint64(count) - 1
	l.nextOffset += uint64(count)
	if offset%l.config.IndexEvery == 0 {
		var entry [16]byte
		binary.BigEndian.PutUint64(entry[:8], offset)
		binary.BigEndian.PutUint64(entry[8:], uint64(position))
		if _, err := l.active.index.Write(entry[:]); err != nil {
			return 0, err
		}
		l.active.entries = append(l.active.entries, indexEntry{offset: offset, position: position})
	}
	return offset, nil
}

// Sync flushes the active data and sparse-index files to durable storage.
func (l *PartitionLog) Sync() error {
	if err := l.active.index.Sync(); err != nil {
		return err
	}
	return l.active.file.Sync()
}

// ReadFrom returns ordered records at or after offset within the requested bounds.
func (l *PartitionLog) ReadFrom(offset uint64, maxRecords int, maxBytes int) ([]Record, error) {
	if maxRecords <= 0 || maxBytes <= 0 || offset == l.nextOffset {
		return nil, nil
	}
	if offset < l.EarliestOffset() {
		return nil, ErrOffsetUnavailable
	}
	if offset > l.nextOffset {
		return nil, fmt.Errorf("offset %d is beyond log end", offset)
	}
	records := make([]Record, 0, maxRecords)
	used := 0
	for seg := l.segmentFor(offset); seg != nil && len(records) < maxRecords && used < maxBytes; seg = l.nextSegment(seg) {
		start := offset
		if seg.base > start {
			start = seg.base
		}
		more, err := l.readSegment(seg, start, maxRecords-len(records), maxBytes-used)
		if err != nil {
			return nil, err
		}
		for _, record := range more {
			used += len(record.Data)
		}
		records = append(records, more...)
	}
	return records, nil
}

func (l *PartitionLog) readSegment(seg *segment, offset uint64, maxRecords, maxBytes int) ([]Record, error) {
	if maxRecords <= 0 || maxBytes <= 0 {
		return nil, nil
	}
	file, err := os.Open(seg.path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	if _, err := file.Seek(seg.seekPosition(offset), io.SeekStart); err != nil {
		return nil, err
	}
	reader := bufio.NewReader(file)
	records := make([]Record, 0, maxRecords)
	used := 0
	for len(records) < maxRecords {
		var header [recordHeaderSize]byte
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			break
		}
		size := binary.BigEndian.Uint32(header[:4])
		recordOffset := binary.BigEndian.Uint64(header[4:12])
		count := binary.BigEndian.Uint16(header[12:14])
		flags := binary.BigEndian.Uint16(header[14:16])
		data := make([]byte, size)
		if _, err := io.ReadFull(reader, data); err != nil {
			return nil, err
		}
		if recordOffset+uint64(count) <= offset {
			continue
		}
		if used+len(data) > maxBytes && len(records) > 0 {
			break
		}
		records = append(records, Record{Offset: recordOffset, Flags: flags, Count: count, Data: data})
		used += len(data)
	}
	return records, nil
}

// EarliestOffset returns the first offset still retained by this partition.
func (l *PartitionLog) EarliestOffset() uint64 {
	if len(l.segments) == 0 {
		return 0
	}
	return l.segments[0].base
}

// NextOffset returns the offset that the next append will receive.
func (l *PartitionLog) NextOffset() uint64 { return l.nextOffset }

// Close releases all active segment and index file handles.
func (l *PartitionLog) Close() error {
	var first error
	for _, seg := range l.segments {
		if err := seg.index.Close(); err != nil && first == nil {
			first = err
		}
		if err := seg.file.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// Retain removes only closed segments that exceed the configured age or byte limit.
func (l *PartitionLog) Retain(maxAge time.Duration, maxBytes int64) error {
	if len(l.segments) <= 1 || (maxAge <= 0 && maxBytes <= 0) {
		return nil
	}
	total := int64(0)
	for _, seg := range l.segments {
		total += seg.size
	}
	now := time.Now()
	keep := make([]*segment, 0, len(l.segments))
	for i, seg := range l.segments {
		if i == len(l.segments)-1 {
			keep = append(keep, seg)
			continue
		}
		info, err := os.Stat(seg.path)
		if err != nil {
			return err
		}
		expired := maxAge > 0 && now.Sub(info.ModTime()) >= maxAge
		overSize := maxBytes > 0 && total > maxBytes
		if !expired && !overSize {
			keep = append(keep, seg)
			continue
		}
		if err := seg.index.Close(); err != nil {
			return err
		}
		if err := seg.file.Close(); err != nil {
			return err
		}
		if err := os.Remove(seg.path); err != nil {
			return err
		}
		if err := os.Remove(strings.TrimSuffix(seg.path, ".log") + ".idx"); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		total -= seg.size
	}
	l.segments = keep
	return nil
}

func (l *PartitionLog) newSegment(base uint64) error {
	path := filepath.Join(l.dir, fmt.Sprintf("%020d.log", base))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o640)
	if err != nil {
		return err
	}
	index, err := os.OpenFile(strings.TrimSuffix(path, ".log")+".idx", os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o640)
	if err != nil {
		file.Close()
		return err
	}
	seg := &segment{base: base, path: path, file: file, index: index, last: base}
	l.segments = append(l.segments, seg)
	l.active = seg
	return nil
}

func (l *PartitionLog) segmentFor(offset uint64) *segment {
	for i := len(l.segments) - 1; i >= 0; i-- {
		if l.segments[i].base <= offset {
			return l.segments[i]
		}
	}
	return nil
}

func (l *PartitionLog) nextSegment(current *segment) *segment {
	for i, seg := range l.segments {
		if seg == current && i+1 < len(l.segments) {
			return l.segments[i+1]
		}
	}
	return nil
}

func openRecoveredSegment(path string, base, indexEvery uint64) (*segment, uint64, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0o640)
	if err != nil {
		return nil, 0, err
	}
	valid, last, next, entries, err := scanSegment(file, base, indexEvery)
	if err != nil {
		file.Close()
		return nil, 0, err
	}
	if err := file.Truncate(valid); err != nil {
		file.Close()
		return nil, 0, err
	}
	if _, err := file.Seek(0, io.SeekEnd); err != nil {
		file.Close()
		return nil, 0, err
	}
	indexPath := strings.TrimSuffix(path, ".log") + ".idx"
	index, err := os.OpenFile(indexPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC|os.O_APPEND, 0o640)
	if err != nil {
		file.Close()
		return nil, 0, err
	}
	for _, entry := range entries {
		if _, err := index.Write(entry[:]); err != nil {
			index.Close()
			file.Close()
			return nil, 0, err
		}
	}
	memoryIndex := make([]indexEntry, len(entries))
	for i, entry := range entries {
		memoryIndex[i] = indexEntry{offset: binary.BigEndian.Uint64(entry[:8]), position: int64(binary.BigEndian.Uint64(entry[8:]))}
	}
	return &segment{base: base, path: path, file: file, index: index, entries: memoryIndex, size: valid, last: last}, next, nil
}

func (s *segment) seekPosition(offset uint64) int64 {
	position := int64(0)
	for _, entry := range s.entries {
		if entry.offset > offset {
			break
		}
		position = entry.position
	}
	return position
}

func scanSegment(file *os.File, base, indexEvery uint64) (int64, uint64, uint64, [][16]byte, error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return 0, 0, 0, nil, err
	}
	reader := bufio.NewReader(file)
	position := int64(0)
	next := base
	last := base
	entries := make([][16]byte, 0)
	for {
		var header [recordHeaderSize]byte
		if _, err := io.ReadFull(reader, header[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return position, last, next, entries, nil
			}
			return 0, 0, 0, nil, err
		}
		size := binary.BigEndian.Uint32(header[:4])
		offset := binary.BigEndian.Uint64(header[4:12])
		count := binary.BigEndian.Uint16(header[12:14])
		if size == 0 || count == 0 || offset != next {
			return position, last, next, entries, nil
		}
		if _, err := io.CopyN(io.Discard, reader, int64(size)); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return position, last, next, entries, nil
			}
			return 0, 0, 0, nil, err
		}
		if offset%indexEvery == 0 {
			var entry [16]byte
			binary.BigEndian.PutUint64(entry[:8], offset)
			binary.BigEndian.PutUint64(entry[8:], uint64(position))
			entries = append(entries, entry)
		}
		position += recordHeaderSize + int64(size)
		last = offset + uint64(count) - 1
		next = offset + uint64(count)
	}
}

func segmentBase(path string) (uint64, error) {
	name := strings.TrimSuffix(filepath.Base(path), ".log")
	return strconv.ParseUint(name, 10, 64)
}
