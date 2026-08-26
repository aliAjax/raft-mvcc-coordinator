package domain

import (
	"errors"
	"net/url"
	"strings"
)

var ErrInvalidPeer = errors.New("invalid peer")

type Peer struct {
	ID  string `json:"id"`
	URL string `json:"url"`
}

func Validate(p Peer) error {
	if strings.TrimSpace(p.ID) == "" {
		return ErrInvalidPeer
	}
	u, err := url.Parse(p.URL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ErrInvalidPeer
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return ErrInvalidPeer
	}
	return nil
}
