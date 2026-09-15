package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Annany2002/flux/client"
	"github.com/Annany2002/flux/internal/protocol"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: flux publish|consume|seek|committed [flags]")
	}
	switch os.Args[1] {
	case "publish":
		publish(os.Args[2:])
	case "consume":
		consume(os.Args[2:])
	case "seek":
		seek(os.Args[2:])
	case "committed":
		committed(os.Args[2:])
	default:
		log.Fatal("usage: flux publish|consume|seek|committed [flags]")
	}
}

func publish(args []string) {
	flags := flag.NewFlagSet("publish", flag.ExitOnError)
	address := flags.String("address", "127.0.0.1:7411", "broker address")
	topic := flags.Uint("topic", 1, "topic ID")
	partition := flags.Uint("partition", 0, "partition ID")
	data := flags.String("data", "", "message data")
	producerID := flags.String("producer", "", "optional producer ID for idempotent publish")
	seqNum := flags.Uint64("seq", 0, "optional sequence number for idempotent publish")
	compress := flags.Bool("compress", false, "compress payload with Snappy")
	_ = flags.Parse(args)
	connection, err := client.Dial(*address, 5*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	defer connection.Close()

	var offset uint64
	if *producerID != "" {
		if *compress {
			offset, err = connection.PublishIdempotentCompressed(uint16(*topic), uint16(*partition), *producerID, *seqNum, []byte(*data))
		} else {
			offset, err = connection.PublishIdempotent(uint16(*topic), uint16(*partition), *producerID, *seqNum, []byte(*data))
		}
	} else {
		if *compress {
			offset, err = connection.PublishCompressed(uint16(*topic), uint16(*partition), []byte(*data))
		} else {
			offset, err = connection.Publish(uint16(*topic), uint16(*partition), []byte(*data))
		}
	}
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(offset)
}

func consume(args []string) {
	flags := flag.NewFlagSet("consume", flag.ExitOnError)
	address := flags.String("address", "127.0.0.1:7411", "broker address")
	topic := flags.Uint("topic", 1, "topic ID")
	partition := flags.Uint("partition", 0, "partition ID")
	consumer := flags.String("consumer", "demo", "durable consumer name")
	start := flags.String("start", "earliest", "earliest or latest")
	follow := flags.Bool("follow", false, "continuously fetch new messages")
	poll := flags.Duration("poll", 500*time.Millisecond, "delay between empty fetches when following")
	_ = flags.Parse(args)
	position := protocol.Earliest
	if *start == "latest" {
		position = protocol.Latest
	} else if *start != "earliest" {
		log.Fatal("start must be earliest or latest")
	}
	if *poll <= 0 {
		log.Fatal("poll must be positive")
	}
	connection, err := client.Dial(*address, 5*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	defer connection.Close()
	subscription, err := connection.Subscribe(uint16(*topic), uint16(*partition), *consumer, position)
	if err != nil {
		log.Fatal(err)
	}
	stop := make(chan os.Signal, 1)
	if *follow {
		signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
		defer signal.Stop(stop)
	}
	for {
		records, err := connection.Fetch(subscription, 100, 1<<20)
		if err != nil {
			log.Fatal(err)
		}
		for _, record := range records {
			fmt.Printf("%d %s\n", record.Offset, record.Data)
			if err := connection.Ack(subscription, record.Offset); err != nil {
				log.Fatal(err)
			}
		}
		if !*follow {
			return
		}
		if len(records) == 0 {
			select {
			case <-stop:
				return
			case <-time.After(*poll):
			}
		}
	}
}

func seek(args []string) {
	flags := flag.NewFlagSet("seek", flag.ExitOnError)
	address := flags.String("address", "127.0.0.1:7411", "broker address")
	topic := flags.Uint("topic", 1, "topic ID")
	partition := flags.Uint("partition", 0, "partition ID")
	consumer := flags.String("consumer", "demo", "durable consumer name")
	to := flags.String("to", "earliest", "target: earliest, latest, or offset N")
	_ = flags.Parse(args)

	connection, err := client.Dial(*address, 5*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	defer connection.Close()

	sub := client.Subscription{TopicID: uint16(*topic), Partition: uint16(*partition), Consumer: *consumer}
	var target protocol.SeekTarget
	var offset uint64
	switch *to {
	case "earliest":
		target = protocol.SeekEarliest
	case "latest":
		target = protocol.SeekLatest
	default:
		target = protocol.SeekOffset
		if _, err := fmt.Sscanf(*to, "%d", &offset); err != nil {
			log.Fatalf("invalid seek target %q: must be earliest, latest, or an offset integer", *to)
		}
	}

	newOffset, err := connection.Seek(sub, target, offset)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("seek successful: consumer %s at offset %d\n", *consumer, newOffset)
}

func committed(args []string) {
	flags := flag.NewFlagSet("committed", flag.ExitOnError)
	address := flags.String("address", "127.0.0.1:7411", "broker address")
	topic := flags.Uint("topic", 1, "topic ID")
	partition := flags.Uint("partition", 0, "partition ID")
	consumer := flags.String("consumer", "demo", "durable consumer name")
	_ = flags.Parse(args)

	connection, err := client.Dial(*address, 5*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	defer connection.Close()

	offset, exists, err := connection.Committed(uint16(*topic), uint16(*partition), *consumer)
	if err != nil {
		log.Fatal(err)
	}
	if !exists {
		fmt.Printf("consumer %s has no committed offset on topic %d partition %d\n", *consumer, *topic, *partition)
	} else {
		fmt.Printf("consumer %s committed offset: %d\n", *consumer, offset)
	}
}
