package domain

import "time"

type Metadata struct {
	ID        string    `json:"id"`
	Index     uint64    `json:"index"`
	Term      uint64    `json:"term"`
	Revision  uint64    `json:"revision"`
	SHA256    string    `json:"sha256"`
	Size      int64     `json:"size"`
	CreatedAt time.Time `json:"created_at"`
}
type Envelope struct {
	Metadata Metadata `json:"metadata"`
	Payload  []byte   `json:"payload"`
}
type InstallResult struct {
	Metadata         Metadata  `json:"metadata"`
	ReplacedRevision uint64    `json:"replaced_revision"`
	InstalledAt      time.Time `json:"installed_at"`
}
