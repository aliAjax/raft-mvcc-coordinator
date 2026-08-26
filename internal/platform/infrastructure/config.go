package infrastructure

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/enterprise-labs/raft-mvcc-coordinator/internal/platform/domain"
)

func Load(path string) (domain.Config, error) {
	c := domain.DefaultConfig()
	if path != "" {
		f, err := os.Open(path)
		if err != nil {
			return c, fmt.Errorf("open config: %w", err)
		}
		defer f.Close()
		s := bufio.NewScanner(f)
		for s.Scan() {
			line := strings.TrimSpace(strings.SplitN(s.Text(), "#", 2)[0])
			if line == "" || !strings.Contains(line, ":") {
				continue
			}
			parts := strings.SplitN(line, ":", 2)
			apply(&c, strings.TrimSpace(parts[0]), strings.Trim(strings.TrimSpace(parts[1]), "\"'"))
		}
		if err := s.Err(); err != nil {
			return c, fmt.Errorf("scan config: %w", err)
		}
	}
	for _, pair := range [][2]string{{"node_id", os.Getenv("COORD_NODE_ID")}, {"listen", os.Getenv("COORD_LISTEN")}, {"grpc_listen", os.Getenv("COORD_GRPC_LISTEN")}, {"data_dir", os.Getenv("COORD_DATA_DIR")}, {"advertise_url", os.Getenv("COORD_ADVERTISE_URL")}, {"peers", os.Getenv("COORD_PEERS")}, {"token", os.Getenv("COORD_TOKEN")}} {
		if pair[1] != "" {
			apply(&c, pair[0], pair[1])
		}
	}
	if v := os.Getenv("COORD_FSYNC"); v != "" {
		c.Fsync, _ = strconv.ParseBool(v)
	}
	if c.NodeID == "" || c.Listen == "" || c.DataDir == "" {
		return c, fmt.Errorf("node_id, listen and data_dir are required")
	}
	return c, nil
}

func apply(c *domain.Config, key, value string) {
	switch key {
	case "node_id":
		c.NodeID = value
	case "listen":
		c.Listen = value
	case "grpc_listen":
		c.GRPCListen = value
	case "data_dir":
		c.DataDir = value
	case "advertise_url":
		c.AdvertiseURL = value
	case "token":
		c.Token = value
	case "peers":
		c.Peers = map[string]string{}
		for _, p := range strings.Split(value, ",") {
			if kv := strings.SplitN(strings.TrimSpace(p), "=", 2); len(kv) == 2 {
				c.Peers[kv[0]] = kv[1]
			}
		}
	case "election_timeout":
		if d, e := time.ParseDuration(value); e == nil {
			c.ElectionTimeout = d
		}
	case "heartbeat_interval":
		if d, e := time.ParseDuration(value); e == nil {
			c.HeartbeatInterval = d
		}
	case "request_timeout":
		if d, e := time.ParseDuration(value); e == nil {
			c.RequestTimeout = d
		}
	case "max_body_bytes":
		if n, e := strconv.ParseInt(value, 10, 64); e == nil {
			c.MaxBodyBytes = n
		}
	case "rate_per_second":
		if n, e := strconv.Atoi(value); e == nil {
			c.RatePerSecond = n
		}
	case "snapshot_threshold":
		if n, e := strconv.ParseUint(value, 10, 64); e == nil {
			c.SnapshotThreshold = n
		}
	case "wal_segment_bytes":
		if n, e := strconv.ParseInt(value, 10, 64); e == nil {
			c.WALSegmentBytes = n
		}
	case "fsync":
		c.Fsync, _ = strconv.ParseBool(value)
	}
}
