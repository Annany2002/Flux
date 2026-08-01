package main

import (
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/Annany2002/flux/internal/broker"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	configPath := flag.String("config", "flux.json", "broker configuration path")
	listenAddress := flag.String("listen", "127.0.0.1:7411", "TCP listen address")
	metricsAddress := flag.String("metrics", "", "HTTP metrics listen address (e.g. 127.0.0.1:9090)")
	flag.Parse()
	config, err := broker.LoadConfig(*configPath)
	if err != nil {
		slog.Error("failed to load configuration", "error", err)
		os.Exit(1)
	}
	if *metricsAddress != "" {
		config.MetricsAddress = *metricsAddress
	}
	instance, err := broker.New(config)
	if err != nil {
		slog.Error("failed to initialize broker", "error", err)
		os.Exit(1)
	}
	defer instance.Close()
	listener, err := net.Listen("tcp", *listenAddress)
	if err != nil {
		slog.Error("failed to listen on TCP address", "address", *listenAddress, "error", err)
		os.Exit(1)
	}
	defer listener.Close()

	if config.MetricsAddress != "" {
		metricsListener, err := net.Listen("tcp", config.MetricsAddress)
		if err != nil {
			slog.Error("failed to listen on metrics address", "address", config.MetricsAddress, "error", err)
			os.Exit(1)
		}
		defer metricsListener.Close()
		server := &http.Server{Handler: instance.MetricsHandler()}
		go func() {
			_ = server.Serve(metricsListener)
		}()
		slog.Info("metrics server started", "address", config.MetricsAddress)
	}

	go func() {
		signals := make(chan os.Signal, 1)
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
		<-signals
		listener.Close()
		instance.Close()
	}()
	slog.Info("broker started", "address", *listenAddress, "data_dir", config.DataDir)
	if err := instance.Serve(listener); err != nil {
		slog.Error("broker serve error", "error", err)
		os.Exit(1)
	}
}
