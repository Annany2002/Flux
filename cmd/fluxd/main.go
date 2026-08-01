package main

import (
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/Annany2002/flux/internal/broker"
)

func main() {
	configPath := flag.String("config", "flux.json", "broker configuration path")
	listenAddress := flag.String("listen", "127.0.0.1:7411", "TCP listen address")
	metricsAddress := flag.String("metrics", "", "HTTP metrics listen address (e.g. 127.0.0.1:9090)")
	flag.Parse()
	config, err := broker.LoadConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	if *metricsAddress != "" {
		config.MetricsAddress = *metricsAddress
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

	if config.MetricsAddress != "" {
		metricsListener, err := net.Listen("tcp", config.MetricsAddress)
		if err != nil {
			log.Fatal(err)
		}
		defer metricsListener.Close()
		server := &http.Server{Handler: instance.MetricsHandler()}
		go func() {
			_ = server.Serve(metricsListener)
		}()
		log.Printf("event=metrics_started address=%s", config.MetricsAddress)
	}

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
