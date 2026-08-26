package adapter

import (
	"encoding/json"
	"fmt"
	md "github.com/enterprise-labs/raft-mvcc-coordinator/internal/mvcc/domain"
)

func EncodeOperation(op md.Operation) ([]byte, error) {
	data, err := json.Marshal(op)
	if err != nil {
		return nil, fmt.Errorf("encode MVCC operation: %w", err)
	}
	return data, nil
}
func DecodeOperation(data []byte) (md.Operation, error) {
	var op md.Operation
	if err := json.Unmarshal(data, &op); err != nil {
		return op, fmt.Errorf("decode MVCC operation: %w", err)
	}
	return op, nil
}
