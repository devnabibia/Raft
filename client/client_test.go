package client

import (
	"context"
	"strings"
	"testing"
)

func TestNewTrimsAndDropsEmptyAddresses(t *testing.T) {
	c := New(" 127.0.0.1:8001 ", "", "  ", "127.0.0.1:8002")
	if len(c.addrs) != 2 {
		t.Fatalf("expected 2 configured addresses, got %d: %#v", len(c.addrs), c.addrs)
	}
	if c.addrs[0] != "127.0.0.1:8001" || c.addrs[1] != "127.0.0.1:8002" {
		t.Fatalf("unexpected normalized addresses: %#v", c.addrs)
	}
}

func TestRequestWithoutAddressesReturnsError(t *testing.T) {
	c := New("", "  ")
	_, err := c.Get(context.Background(), "missing")
	if err == nil || !strings.Contains(err.Error(), "no cluster addresses configured") {
		t.Fatalf("expected clear missing-address error, got %v", err)
	}
}
