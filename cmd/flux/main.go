package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/Annany2002/flux/client"
	"github.com/Annany2002/flux/internal/protocol"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: flux publish|consume [flags]")
	}
	switch os.Args[1] {
	case "publish":
		publish(os.Args[2:])
	case "consume":
		consume(os.Args[2:])
	default:
		log.Fatal("usage: flux publish|consume [flags]")
	}
}

func publish(args []string) {
	flags := flag.NewFlagSet("publish", flag.ExitOnError)
	address := flags.String("address", "127.0.0.1:7411", "broker address")
	topic := flags.Uint("topic", 1, "topic ID")
	partition := flags.Uint("partition", 0, "partition ID")
	data := flags.String("data", "", "message data")
	flags.Parse(args)
	connection, err := client.Dial(*address, 5*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	defer connection.Close()
	offset, err := connection.Publish(uint16(*topic), uint16(*partition), []byte(*data))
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
	flags.Parse(args)
	position := protocol.Earliest
	if *start == "latest" {
		position = protocol.Latest
	} else if *start != "earliest" {
		log.Fatal("start must be earliest or latest")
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
}
