package main

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/Abdullah-Al-Noman-Shagor/Kafka-Clone/kafka"
)

func main_connection() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cm := kafka.NewConnectionManager()
	cm.StartCleanUp(ctx, 30*time.Second, 5*time.Second)

	fmt.Println("ConnectionManager cleanup started. Press Ctrl+C to stop.")

	// Start a real TCP listener to simulate clients
	listener, err := net.Listen("tcp", "127.0.0.1:9001")
	if err != nil {
		panic(err)
	}
	defer listener.Close()

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			cm.AddClient(conn)
			fmt.Println("Client added:", conn.RemoteAddr())
		}
	}()

	// Simulate a client connecting
	go func() {
		conn, err := net.Dial("tcp", "127.0.0.1:9001")
		if err != nil {
			panic(err)
		}
		defer conn.Close()
		fmt.Println("Fake client connected:", conn.RemoteAddr())
		time.Sleep(10 * time.Second) // keep connection alive
	}()

	time.Sleep(15 * time.Second)
	cancel()
	fmt.Println("ConnectionManager cleanup stopped.")
}
