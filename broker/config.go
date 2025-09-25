package broker

import (
	"net"
	"time"
)

type BrokerConfig struct {
	Host            string
	Port            int
	IdleTimeout     time.Duration
	CleanupInterval time.Duration
	MaxClients      int
}
type ConsumerConfig struct {
	Subscribers  []net.Conn
	MaxConsumers int
}
