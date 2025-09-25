package kafka

import (
	"net"
	"sync"
)

type Topic struct {
	Name        string
	Messages    [][]byte
	mu          sync.Mutex
	Subscribers map[net.Conn]struct{}
}

func NewTopic(name string) *Topic {
	return &Topic{
		Name:     name,
		Messages: make([][]byte, 0),
	}

}

func (t *Topic) Publish(msg []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Messages = append(t.Messages, msg)

}
func (t *Topic) Consume() [][]byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	msgs := make([][]byte, len(t.Messages))
	copy(msgs, t.Messages)
	return msgs
}
