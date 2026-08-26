package domain

import "time"

type Config struct {
	NodeID            string
	Listen            string
	GRPCListen        string
	DataDir           string
	AdvertiseURL      string
	Peers             map[string]string
	Token             string
	ElectionTimeout   time.Duration
	HeartbeatInterval time.Duration
	RequestTimeout    time.Duration
	MaxBodyBytes      int64
	RatePerSecond     int
	SnapshotThreshold uint64
	WALSegmentBytes   int64
	Fsync             bool
}

func DefaultConfig() Config {
	return Config{NodeID: "node1", Listen: ":18331", GRPCListen: ":19331", DataDir: "./data/node1", AdvertiseURL: "http://127.0.0.1:18331", Peers: map[string]string{}, Token: "development-token", ElectionTimeout: 1200 * time.Millisecond, HeartbeatInterval: 200 * time.Millisecond, RequestTimeout: 5 * time.Second, MaxBodyBytes: 1 << 20, RatePerSecond: 100, SnapshotThreshold: 1000, WALSegmentBytes: 16 << 20, Fsync: true}
}
