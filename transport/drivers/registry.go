// Package drivers assembles the built-in transports without import-time registration.
package drivers

import (
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/kcp"
	"github.com/invokerw/we-net/transport/tcp"
	"github.com/invokerw/we-net/transport/ws"
)

// NewRegistry installs tcp, ws, wss and kcp. Explicit drivers override built-ins by scheme.
func NewRegistry(overrides ...transport.Driver) (*transport.Registry, error) {
	r := new(transport.Registry)
	custom := make(map[string]bool)
	for _, d := range overrides {
		if err := r.Register(d); err != nil {
			return nil, err
		}
		custom[d.Scheme()] = true
	}
	for _, d := range []transport.Driver{tcp.New(), ws.New(), ws.NewTLS(), kcp.New()} {
		if !custom[d.Scheme()] {
			if err := r.Register(d); err != nil {
				return nil, err
			}
		}
	}
	return r, nil
}
