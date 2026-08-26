package adapter

import (
	"encoding/json"
	"fmt"
	md "github.com/enterprise-labs/raft-mvcc-coordinator/internal/membership/domain"
)

func Encode(c md.Configuration) ([]byte, error) {
	data, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("encode membership: %w", err)
	}
	return data, nil
}
func Decode(data []byte) (md.Configuration, error) {
	var c md.Configuration
	if err := json.Unmarshal(data, &c); err != nil {
		return c, fmt.Errorf("decode membership: %w", err)
	}
	return c, nil
}
