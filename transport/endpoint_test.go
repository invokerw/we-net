package transport_test

import (
	"testing"

	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/tcp"
)

func TestParseEndpoint(t *testing.T) {
	for _, valid := range []string{"tcp://127.0.0.1:0", "ws://[::1]:7001/game", "wss://example.org:443/game", "kcp://[fe80::1%25en0]:65535"} {
		if _, err := transport.ParseEndpoint(valid); err != nil {
			t.Errorf("ParseEndpoint(%q): %v", valid, err)
		}
	}
	for _, invalid := range []string{"127.0.0.1:7000", "tcp://:70", "ws://example.org/game", "tcp://localhost:65536", "tcp://localhost:abc", "tcp://::1:7000", "ws://user@localhost:80/", "ws://localhost:80/?q=x", "ws://localhost:80/#"} {
		if _, err := transport.ParseEndpoint(invalid); err == nil {
			t.Errorf("accepted endpoint %q", invalid)
		}
	}
}

func TestRegistry(t *testing.T) {
	var registry transport.Registry
	driver := tcp.New()
	if err := registry.Register(driver); err != nil {
		t.Fatal(err)
	}
	if err := registry.Register(tcp.New()); err == nil {
		t.Fatal("duplicate registration succeeded")
	}
	got, err := registry.Lookup("TCP://127.0.0.1:0")
	if got != driver || err != nil {
		t.Fatalf("lookup = %v, %v", got, err)
	}
	if _, err := registry.Lookup("ws://127.0.0.1:8000/game"); err == nil {
		t.Fatal("lookup of an unregistered driver succeeded")
	}
}
