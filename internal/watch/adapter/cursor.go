package adapter

import (
	"fmt"
	"strconv"
)

func EncodeCursor(revision uint64) string { return strconv.FormatUint(revision, 36) }
func DecodeCursor(value string) (uint64, error) {
	revision, err := strconv.ParseUint(value, 36, 64)
	if err != nil {
		return 0, fmt.Errorf("decode watch cursor: %w", err)
	}
	return revision, nil
}
