package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// ConsumerKey uniquely identifies a durable consumer within a topic partition.
type ConsumerKey struct {
	TopicID   uint16
	Partition uint16
	Name      string
}

// ConsumerStore persists the most recently acknowledged offset for each consumer.
type ConsumerStore struct {
	mu        sync.RWMutex
	positions map[ConsumerKey]uint64
	file      *os.File
}

// OpenConsumerStore restores durable offsets and opens the append-only metadata log.
func OpenConsumerStore(dir string) (*ConsumerStore, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "consumers.log")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o640)
	if err != nil {
		return nil, err
	}
	store := &ConsumerStore{positions: make(map[ConsumerKey]uint64), file: file}
	if err := store.recover(); err != nil {
		file.Close()
		return nil, err
	}
	return store, nil
}

// Position returns the latest committed offset for key.
func (s *ConsumerStore) Position(key ConsumerKey) (uint64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	offset, ok := s.positions[key]
	return offset, ok
}

// Commit durably advances key to offset. Offsets never move backwards.
func (s *ConsumerStore) Commit(key ConsumerKey, offset uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, exists := s.positions[key]; exists && offset < current {
		return errors.New("consumer offsets cannot move backwards")
	}
	if len(key.Name) == 0 || len(key.Name) > 128 {
		return errors.New("invalid consumer name")
	}
	payload := make([]byte, 14+len(key.Name))
	binary.BigEndian.PutUint16(payload[:2], key.TopicID)
	binary.BigEndian.PutUint16(payload[2:4], key.Partition)
	binary.BigEndian.PutUint16(payload[4:6], uint16(len(key.Name)))
	copy(payload[6:6+len(key.Name)], key.Name)
	binary.BigEndian.PutUint64(payload[6+len(key.Name):], offset)
	var size [4]byte
	binary.BigEndian.PutUint32(size[:], uint32(len(payload)))
	if _, err := s.file.Write(size[:]); err != nil {
		return err
	}
	if _, err := s.file.Write(payload); err != nil {
		return err
	}
	// Consumer ACKs are only confirmed after this sync completes.
	if err := s.file.Sync(); err != nil {
		return err
	}
	s.positions[key] = offset
	return nil
}

// SetPosition durably updates key to offset, allowing explicit seeking and repositioning.
func (s *ConsumerStore) SetPosition(key ConsumerKey, offset uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(key.Name) == 0 || len(key.Name) > 128 {
		return errors.New("invalid consumer name")
	}
	payload := make([]byte, 14+len(key.Name))
	binary.BigEndian.PutUint16(payload[:2], key.TopicID)
	binary.BigEndian.PutUint16(payload[2:4], key.Partition)
	binary.BigEndian.PutUint16(payload[4:6], uint16(len(key.Name)))
	copy(payload[6:6+len(key.Name)], key.Name)
	binary.BigEndian.PutUint64(payload[6+len(key.Name):], offset)
	var size [4]byte
	binary.BigEndian.PutUint32(size[:], uint32(len(payload)))
	if _, err := s.file.Write(size[:]); err != nil {
		return err
	}
	if _, err := s.file.Write(payload); err != nil {
		return err
	}
	if err := s.file.Sync(); err != nil {
		return err
	}
	s.positions[key] = offset
	return nil
}

// Close releases the consumer metadata log.
func (s *ConsumerStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.file.Close()
}

func (s *ConsumerStore) recover() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	reader := bufio.NewReader(s.file)
	valid := int64(0)
	for {
		var size [4]byte
		if _, err := io.ReadFull(reader, size[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return err
		}
		n := int(binary.BigEndian.Uint32(size[:]))
		if n < 14 || n > 1024 {
			break
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(reader, payload); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return err
		}
		nameLen := int(binary.BigEndian.Uint16(payload[4:6]))
		if nameLen == 0 || nameLen > 128 || 14+nameLen != len(payload) {
			break
		}
		key := ConsumerKey{TopicID: binary.BigEndian.Uint16(payload[:2]), Partition: binary.BigEndian.Uint16(payload[2:4]), Name: string(payload[6 : 6+nameLen])}
		s.positions[key] = binary.BigEndian.Uint64(payload[6+nameLen:])
		valid += int64(4 + n)
	}
	if err := s.file.Truncate(valid); err != nil {
		return err
	}
	_, err := s.file.Seek(0, io.SeekEnd)
	return err
}
