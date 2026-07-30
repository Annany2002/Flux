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
	flag.Parse()
	if *messages <= 0 || *concurrency <= 0 || *payloadBytes <= 0 {
		log.Fatal("messages, concurrency, and payload-bytes must be positive")
	}
	payload := make([]byte, *payloadBytes)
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
			for index := worker; index < *messages; index += *concurrency {
				before := time.Now()
				if _, err := connection.Publish(uint16(*topic), uint16(*partition), payload); err != nil {
					log.Printf("worker=%d publish_error=%q", worker, err)
					return
				}
				local = append(local, time.Since(before))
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
