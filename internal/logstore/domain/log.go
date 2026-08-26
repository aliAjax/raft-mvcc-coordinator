package domain

import "context"

type Entry struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Type  string `json:"type"`
	Data  []byte `json:"data"`
}

type WAL interface {
	Append(context.Context, Entry) error
	Entries(context.Context, uint64) ([]Entry, error)
	Truncate(context.Context, uint64) error
	LastIndex() uint64
	Close() error
}
