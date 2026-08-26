package adapter

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHTTPTransportPropagatesCancel(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	transport := &HTTPTransport{client: &http.Client{}, token: "", peers: map[string]string{}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var out map[string]interface{}
	err := transport.call(ctx, server.URL, "/", map[string]string{"k": "v"}, &out)
	if err == nil {
		t.Fatal("expected canceled context to abort request")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
