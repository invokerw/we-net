// Package drivers 统一管理内置传输驱动，导入包时不会自动注册。
package drivers

import (
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/kcp"
	"github.com/invokerw/we-net/transport/tcp"
	"github.com/invokerw/we-net/transport/ws"
)

// NewRegistry 注册 tcp、ws、wss 和 kcp 驱动。显式传入的驱动会覆盖同名协议的内置驱动。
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
