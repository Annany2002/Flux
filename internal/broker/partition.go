package broker

import (
	"errors"
	"time"

	"github.com/Annany2002/flux/internal/storage"
)

type publishRequest struct {
	producerID string
	seqNum     uint64
	idempotent bool
	flags      uint8
	count      uint32
	data       []byte
	result     chan publishResult
	offset     uint64
}

type publishResult struct {
	offset uint64
	err    error
}

type readRequest struct {
	offset     uint64
	maxRecords int
	maxBytes   int
	result     chan readResult
}

type readResult struct {
	records []storage.Record
	err     error
}

type bounds struct {
	earliest uint64
	next     uint64
}

// partition serializes all log operations, preserving order without a log mutex.
type partition struct {
	log            *storage.PartitionLog
	publish        chan publishRequest
	reads          chan readRequest
	bounds         chan chan bounds
	stop           chan struct{}
	done           chan struct{}
	syncInterval   time.Duration
	retentionAge   time.Duration
	retentionBytes int64
}

func newPartition(log *storage.PartitionLog, syncInterval, retentionAge time.Duration, retentionBytes int64) *partition {
	p := &partition{log: log, publish: make(chan publishRequest, 1024), reads: make(chan readRequest), bounds: make(chan chan bounds), stop: make(chan struct{}), done: make(chan struct{}), syncInterval: syncInterval, retentionAge: retentionAge, retentionBytes: retentionBytes}
	go p.run()
	return p
}

func (p *partition) ReadFrom(offset uint64, maxRecords, maxBytes int) ([]storage.Record, error) {
	result := make(chan readResult, 1)
	select {
	case p.reads <- readRequest{offset: offset, maxRecords: maxRecords, maxBytes: maxBytes, result: result}:
	case <-p.done:
		return nil, errors.New("partition is closed")
	}
	response := <-result
	return response.records, response.err
}

func (p *partition) Bounds() (uint64, uint64, error) {
	result := make(chan bounds, 1)
	select {
	case p.bounds <- result:
	case <-p.done:
		return 0, 0, errors.New("partition is closed")
	}
	response := <-result
	return response.earliest, response.next, nil
}

func (p *partition) Publish(data []byte) (uint64, error) {
	return p.PublishWithFlags(0, 1, data)
}

func (p *partition) PublishWithFlags(flags uint8, count uint32, data []byte) (uint64, error) {
	if count == 0 {
		count = 1
	}
	result := make(chan publishResult, 1)
	select {
	case p.publish <- publishRequest{flags: flags, count: count, data: append([]byte(nil), data...), result: result}:
	case <-p.done:
		return 0, errors.New("partition is closed")
	}
	response := <-result
	return response.offset, response.err
}

func (p *partition) PublishIdempotent(producerID string, seqNum uint64, data []byte) (uint64, error) {
	return p.PublishIdempotentWithFlags(producerID, seqNum, 0, 1, data)
}

func (p *partition) PublishIdempotentWithFlags(producerID string, seqNum uint64, flags uint8, count uint32, data []byte) (uint64, error) {
	if count == 0 {
		count = 1
	}
	result := make(chan publishResult, 1)
	select {
	case p.publish <- publishRequest{producerID: producerID, seqNum: seqNum, idempotent: true, flags: flags, count: count, data: append([]byte(nil), data...), result: result}:
	case <-p.done:
		return 0, errors.New("partition is closed")
	}
	response := <-result
	return response.offset, response.err
}

func (p *partition) Close() error {
	close(p.stop)
	<-p.done
	return p.log.Close()
}

func (p *partition) run() {
	defer close(p.done)
	interval := p.syncInterval
	if interval <= 0 {
		interval = time.Hour
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var retentionTick *time.Ticker
	var retentionC <-chan time.Time
	if p.retentionAge > 0 || p.retentionBytes > 0 {
		retentionTick = time.NewTicker(time.Minute)
		retentionC = retentionTick.C
		defer retentionTick.Stop()
	}
	pending := make([]publishRequest, 0, 64)
	dedup := make(map[string]map[uint64]uint64)
	flush := func() {
		if p.retentionAge > 0 || p.retentionBytes > 0 {
			_ = p.log.Retain(p.retentionAge, p.retentionBytes)
		}
		if len(pending) == 0 {
			return
		}
		err := p.log.Sync()
		for _, request := range pending {
			request.result <- publishResult{offset: request.offset, err: err}
		}
		pending = pending[:0]
	}
	for {
		select {
		case request := <-p.publish:
			if request.idempotent {
				if producerMap, ok := dedup[request.producerID]; ok {
					if existingOffset, found := producerMap[request.seqNum]; found {
						request.result <- publishResult{offset: existingOffset, err: nil}
						continue
					}
				}
			}
			count := request.count
			if count == 0 {
				count = 1
			}
			offset, err := p.log.AppendBatch(request.data, uint16(request.flags), uint16(count))
			if err != nil {
				request.result <- publishResult{err: err}
				continue
			}
			if request.idempotent {
				if dedup[request.producerID] == nil {
					dedup[request.producerID] = make(map[uint64]uint64)
				}
				dedup[request.producerID][request.seqNum] = offset
			}
			request.offset = offset
			pending = append(pending, request)
			if p.syncInterval == 0 {
				flush()
			}
		case <-ticker.C:
			flush()
		case request := <-p.reads:
			records, err := p.log.ReadFrom(request.offset, request.maxRecords, request.maxBytes)
			request.result <- readResult{records: records, err: err}
		case response := <-p.bounds:
			response <- bounds{earliest: p.log.EarliestOffset(), next: p.log.NextOffset()}
		case <-retentionC:
			_ = p.log.Retain(p.retentionAge, p.retentionBytes)
		case <-p.stop:
			flush()
			return
		}
	}
}
