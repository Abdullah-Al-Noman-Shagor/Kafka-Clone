package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Abdullah-Al-Noman-Shagor/Kafka-Clone/broker"
)

func main() {
	cfg := broker.BrokerConfig{
		Host:            "0.0.0.0",
		Port:            9092,
		IdleTimeout:     5 * time.Minute,
		CleanupInterval: 1 * time.Minute,
		MaxClients:      100,
	}
	b := broker.NewBroker(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Run broker in goroutine
	go func() {
		if err := b.Start(ctx); err != nil {
			fmt.Println("Broker exited with error:", err)
		}
	}()

	fmt.Println("Press Ctrl+C to stop the broker...")

	// Block until signal received
	<-sigCh
	fmt.Println("\nShutting down broker...")

	// Stop broker gracefully
	b.Stop()

	fmt.Println("Broker stopped successfully")
}
