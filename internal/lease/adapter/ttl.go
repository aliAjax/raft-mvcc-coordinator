package adapter

import (
	"fmt"
	"time"
)

func ParseTTL(seconds int64) (time.Duration, error) {
	if seconds <= 0 {
		return 0, fmt.Errorf("TTL must be positive")
	}
	duration := time.Duration(seconds) * time.Second
	if duration/time.Second != time.Duration(seconds) {
		return 0, fmt.Errorf("TTL overflow")
	}
	return duration, nil
}
