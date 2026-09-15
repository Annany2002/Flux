package main

import (
	"flag"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/Annany2002/flux/client"
)

func main() {
	address := flag.String("address", "127.0.0.1:7411", "broker address")
	topic := flag.Uint("topic", 1, "topic ID")
	partition := flag.Uint("partition", 0, "partition ID")
	messages := flag.Int("messages", 10000, "messages to publish")
	concurrency := flag.Int("concurrency", 1, "publisher connections")
	payloadBytes := flag.Int("payload-bytes", 256, "payload size")
	compress := flag.Bool("compress", false, "compress payload with Snappy")
	batchSize := flag.Int("batch-size", 1, "messages per batch")
	flag.Parse()
	if *messages <= 0 || *concurrency <= 0 || *payloadBytes <= 0 || *batchSize <= 0 {
		log.Fatal("messages, concurrency, payload-bytes, and batch-size must be positive")
	}
	payload := make([]byte, *payloadBytes)
	batch := make([][]byte, *batchSize)
	for i := range batch {
		batch[i] = payload
	}
	latencies := make([]time.Duration, 0, *messages)
	var mu sync.Mutex
	var wait sync.WaitGroup
	start := time.Now()
	for worker := range *concurrency {
		wait.Add(1)
		go func(worker int) {
			defer wait.Done()
			connection, err := client.Dial(*address, 5*time.Second)
			if err != nil {
				log.Printf("worker=%d dial_error=%q", worker, err)
				return
			}
			defer connection.Close()
			local := make([]time.Duration, 0, *messages / *concurrency)
			for index := worker; index < *messages; index += *concurrency * *batchSize {
				currBatchSize := *batchSize
				if index+currBatchSize > *messages {
					currBatchSize = *messages - index
				}
				before := time.Now()
				if currBatchSize > 1 {
					subBatch := batch[:currBatchSize]
					if *compress {
						_, err = connection.PublishBatchCompressed(uint16(*topic), uint16(*partition), subBatch)
					} else {
						_, err = connection.PublishBatch(uint16(*topic), uint16(*partition), subBatch)
					}
				} else {
					if *compress {
						_, err = connection.PublishCompressed(uint16(*topic), uint16(*partition), payload)
					} else {
						_, err = connection.Publish(uint16(*topic), uint16(*partition), payload)
					}
				}
				if err != nil {
					log.Printf("worker=%d publish_error=%q", worker, err)
					return
				}
				elapsedItem := time.Since(before)
				for range currBatchSize {
					local = append(local, elapsedItem)
				}
			}
			mu.Lock()
			latencies = append(latencies, local...)
			mu.Unlock()
		}(worker)
	}
	wait.Wait()
	elapsed := time.Since(start)
	if len(latencies) == 0 {
		log.Fatal("no successful publishes")
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	fmt.Printf("published=%d throughput=%.0f msg/s p50=%s p99=%s\n", len(latencies), float64(len(latencies))/elapsed.Seconds(), percentile(latencies, 0.50), percentile(latencies, 0.99))
}

func percentile(values []time.Duration, percentile float64) time.Duration {
	index := int(float64(len(values)-1) * percentile)
	return values[index]
}
