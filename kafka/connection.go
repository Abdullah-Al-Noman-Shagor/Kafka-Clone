package kafka

import (
	"context"
	"net"
	"sync"
	"time"
)

type Client struct {
	Conn       net.Conn
	LastActive time.Time
	Consumer   bool
	TopicName  string
}

type ConnectionManager struct {
	clients map[string]*Client
	mu      sync.Mutex
}

func NewConnectionManager() *ConnectionManager {
	return &ConnectionManager{
		clients: make(map[string]*Client),
	}
}

func (cm *ConnectionManager) AddClient(conn net.Conn) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.clients[conn.RemoteAddr().String()] = &Client{
		Conn:       conn,
		LastActive: time.Now(),
		Consumer:   false,
	}
}

func (cm *ConnectionManager) RemoveClient(addr string) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if client, ok := cm.clients[addr]; ok {
		_ = client.Conn.Close()
		delete(cm.clients, addr)
	}
}

func (cm *ConnectionManager) CloseAll() {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	for addr, client := range cm.clients {
		_ = client.Conn.Close() // ignore error but safe
		delete(cm.clients, addr)
	}
}

func (cm *ConnectionManager) UpdateClient(addr string) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if c, ok := cm.clients[addr]; ok {
		c.LastActive = time.Now()
	}
}
func (cm *ConnectionManager) SubscribeClient(addr string) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if c, ok := cm.clients[addr]; ok {
		c.Consumer = true
	}
}
func (cm *ConnectionManager) GetTopicWiseSubscribedClients() {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if c, ok := cm.clients[addr]; ok {
		c.Consumer = true
	}
}

func (cm *ConnectionManager) GetClient(conn net.Conn) *Client {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if client, ok := cm.clients[conn.RemoteAddr().String()]; ok {
		return client
	}
	return nil
}

func (cm *ConnectionManager) StartCleanUp(ctx context.Context, timeout time.Duration, interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				cm.mu.Lock()
				for addr, client := range cm.clients {
					if time.Since(client.LastActive) > timeout {
						_ = client.Conn.Close()
						delete(cm.clients, addr)
					}
				}
				cm.mu.Unlock()
			}
		}
	}()
}
