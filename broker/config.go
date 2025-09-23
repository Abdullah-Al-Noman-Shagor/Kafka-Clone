package broker

import "time"

type BrokerConfig struct {
	Host            string
	Port            int
	IdleTimeout     time.Duration
	CleanupInterval time.Duration
	MaxClients      int
}
