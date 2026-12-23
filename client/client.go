// Package client 在指定端点建立和恢复游戏会话。
package client

import (
	"crypto/tls"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/protocol/secure"
	"github.com/invokerw/we-net/session"
	"github.com/invokerw/we-net/transport"
	"github.com/invokerw/we-net/transport/drivers"
	"github.com/invokerw/we-net/transport/ws"
)

// EventHandler 处理客户端的逻辑会话事件。
type EventHandler = session.EventHandler

// BuiltinHandler 可嵌入业务类型，这样只需实现关心的事件处理方法。
type BuiltinHandler = session.BuiltinHandler

// Limits 设置客户端本地的待发、接收和重放容量。
type Limits = session.Limits

// ReconnectPolicy 控制拨号重试的指数退避。退避基准从 Initial 开始，最大为 Maximum。
// 链路连续在线达到 StableAfter 后再断线，会重置退避进度并立即重拨。
type ReconnectPolicy struct{ Initial, Maximum, StableAfter time.Duration }

// Option 在 New 创建客户端时应用。
type Option func(*Client) error

// Stats 记录客户端自创建以来的累计计数，以及当前会话的缓冲区占用和链路时延。
type Stats struct {
	DialAttempts    uint64        `json:"dial_attempts"`    // 发起拨号的总次数，含首次建连和重拨
	ResumeAttempts  uint64        `json:"resume_attempts"`  // 通过链路参数检查后发起 RESUME 的次数
	ResumeSuccesses uint64        `json:"resume_successes"` // 收到有效 READY_OK 并提交恢复绑定的次数，补发可能尚未完成
	ResumeFailures  uint64        `json:"resume_failures"`  // 已发起 RESUME 但未成功提交绑定的次数
	Retransmits     uint64        `json:"retransmits"`      // 累计成功补发的上行 DATA 帧数
	Duplicates      uint64        `json:"duplicates"`       // 累计丢弃的重复下行 DATA 帧数
	SendBufBytes    uint64        `json:"send_buf_bytes"`   // 当前会话历史和待写 DATA 的原始载荷字节数，同一条只计一次
	RecvBufBytes    uint64        `json:"recv_buf_bytes"`   // 当前会话的接收缓冲区占用，单位为字节
	RTT             time.Duration `json:"rtt"`              // 当前链路的平滑往返时间，无样本时为 0
}

// Client 同一时间维护一个逻辑会话。会话结束后可再次 Connect，调用 Close 后永久关闭。
type Client struct {
	endpoint   string
	driver     transport.Driver
	overrides  []transport.Driver
	security   secure.ClientPolicy // 新会话的初始策略，自动记住的公钥仅保存在对应会话内
	trustedWSS bool                // 要求使用启用证书验证的内置 WSS 驱动

	policy  ReconnectPolicy
	limits  Limits
	tls     *tls.Config
	handler EventHandler
	logger  *slog.Logger

	// mu 保护 closed、current、totals 和 current.cancel，
	// 也保护 current.engine、current.result 和 current.err 的发布。
	// 同时需要两把锁时，先获取 Client.mu，再获取 Engine.mu。
	mu      sync.Mutex
	closed  bool            // 一旦调用 Client.Close，后续 Connect 均会失败
	current *logicalSession // 并发 Connect 共用的建连或会话，清理完成后置空
	totals  Stats           // 拨号和恢复计数实时更新，补发和重复帧计数在会话结束时并入
}

// New 创建始终连接到 endpoint 的客户端，断线恢复时也使用该地址。
// 客户端默认跟随服务端的加密配置。若传输层未验证对端身份，首次收到的配置可能被替换。
// 可通过 WithServerPublicKey 指定网关公钥，并强制使用加密连接。
func New(endpoint string, handler EventHandler, opts ...Option) (*Client, error) {
	// 先检查端点数量，避免 URL 解析器把第二个端点当作 WS 路径的一部分。
	if strings.Count(endpoint, "://") != 1 {
		return nil, errors.New("client: expected one endpoint")
	}
	if protocol.IsNilHandler(handler) {
		return nil, errors.New("client: nil event handler")
	}
	c := &Client{
		endpoint: endpoint,
		handler:  handler,
		policy:   ReconnectPolicy{100 * time.Millisecond, 5 * time.Second, 30 * time.Second},
		limits:   session.DefaultLimits(),
		logger:   slog.Default(),
	}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("client: nil option")
		}
		if err := opt(c); err != nil {
			return nil, err
		}
	}
	customWSS := (c.tls != nil || c.trustedWSS) && slices.ContainsFunc(c.overrides, func(d transport.Driver) bool { return d.Scheme() == transport.SchemeWSS })
	if c.tls != nil && !customWSS {
		c.overrides = append(c.overrides, ws.NewTLS(ws.WithTLSConfig(c.tls)))
	}
	registry, err := drivers.NewRegistry(c.overrides...)
	if err != nil {
		return nil, err
	}
	c.driver, err = registry.Lookup(endpoint)
	if err != nil {
		return nil, err
	}
	if c.trustedWSS {
		if c.driver.Scheme() != transport.SchemeWSS || customWSS || (c.tls != nil && c.tls.InsecureSkipVerify) {
			return nil, errors.New("client: WithTrustedWSS requires the built-in WSS driver with certificate verification")
		}
	}
	c.overrides, c.tls = nil, nil
	return c, nil
}
