package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/Annany2002/flux/internal/broker"
)

func main() {
	configPath := flag.String("config", "flux.json", "broker configuration path")
	listenAddress := flag.String("listen", "127.0.0.1:7411", "TCP listen address")
	flag.Parse()
	config, err := broker.LoadConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	instance, err := broker.New(config)
	if err != nil {
		log.Fatal(err)
	}
	defer instance.Close()
	listener, err := net.Listen("tcp", *listenAddress)
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	go func() {
		signals := make(chan os.Signal, 1)
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
		<-signals
		listener.Close()
		instance.Close()
	}()
	log.Printf("event=broker_started address=%s data_dir=%s", *listenAddress, config.DataDir)
	if err := instance.Serve(listener); err != nil {
		log.Fatal(err)
	}
}
