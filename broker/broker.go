package broker

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"sync"

	"github.com/Abdullah-Al-Noman-Shagor/Kafka-Clone/kafka"
)

type Broker struct {
	config      BrokerConfig
	connManager *kafka.ConnectionManager
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	listener    net.Listener
}

func NewBroker(cfg BrokerConfig) *Broker {
	ctx, cancel := context.WithCancel(context.Background())
	b := &Broker{
		config:      cfg,
		connManager: kafka.NewConnectionManager(),
		ctx:         ctx,
		cancel:      cancel,
	}
	b.connManager.StartCleanUp(ctx, b.config.IdleTimeout, b.config.CleanupInterval)
	return b
}

func (b *Broker) Start(ctx context.Context) error {
	addr := fmt.Sprintf("%s:%d", b.config.Host, b.config.Port)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	b.listener = ln

	fmt.Println("Broker started at", addr)

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-b.ctx.Done():
				return nil // graceful exit
			default:
				fmt.Println("Accept error:", err)
				continue
			}
		}
		b.connManager.AddClient(conn)
		b.wg.Add(1)
		go b.handleConnection(conn)
	}
}

func (b *Broker) Stop() {
	if b.cancel != nil {
		b.cancel()
	}
	if b.listener != nil {
		_ = b.listener.Close()
	}

	b.connManager.CloseAll()

	// wait for goroutines to finish
	b.wg.Wait()
	fmt.Println("Broker stopped gracefully")
}

func (b *Broker) handleConnection(conn net.Conn) {
	defer b.wg.Done()
	addr := conn.RemoteAddr().String()
	defer b.connManager.RemoveClient(addr)

	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		select {
		case <-b.ctx.Done():
			return
		default:
			msg := scanner.Text()
			fmt.Printf("Received from %s: %s\n", addr, msg)
			b.connManager.UpdateClient(addr)
			_, _ = conn.Write([]byte("Ack: " + msg + "\n"))
		}
	}
}
