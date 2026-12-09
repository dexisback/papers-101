package common

import "time"

// Config holds every tunable number in the system. all 3, the master the client and the chunkserver receives one
type Config struct {
	ChunkSize         int64 //bytes per chunk
	BlockSize         int64 //checksum block inside a chunk
	ReplicationFactor int
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
	GCRetention       time.Duration
	ScrubInterval     time.Duration
}

func DefaultConfig() Config {
	return Config{
		ChunkSize:         64 * 1024 * 1024,
		BlockSize:         64 * 1024,
		ReplicationFactor: 3,
		LeaseDuration:     60 * time.Second,
		HeartbeatInterval: 5 * time.Second, // the paper does not give a number tho
		GCRetention:       3 * 24 * time.Hour,
		ScrubInterval:     time.Hour,
	}
}

func TestConfig() Config {
	return Config{
		ChunkSize:         1024 * 1024,
		BlockSize:         64 * 1024,
		ReplicationFactor: 3,
		LeaseDuration:     2 * time.Second,
		HeartbeatInterval: 200 * time.Millisecond,
		GCRetention:       2 * time.Second,
		ScrubInterval:     500 * time.Millisecond,
	}
}

// acc to paper -- largest single record append allowed = a quearter of a chunk
func (c Config) MaxAppendSize() int64 { return c.ChunkSize / 4 }
