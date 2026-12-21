// Package transport 定义按序双向传输完整记录的接口。
package transport

import (
	"context"
	"errors"
	"net"
)

// Scheme 是传输驱动使用的 URL 协议名。
type Scheme = string

const (
	SchemeTCP Scheme = "tcp"
	SchemeWS  Scheme = "ws"
	SchemeWSS Scheme = "wss"
	SchemeKCP Scheme = "kcp"
)

// MaxRecordSize 是单条记录的字节数上限，包含协议帧头和可能的认证标签。
const MaxRecordSize = 1<<16 - 1

// ErrRecordTooLarge 表示记录长度不在允许的 1 到 65535 字节范围内。
var ErrRecordTooLarge = errors.New("transport: record size outside 1..65535 bytes")

// Link 同一时刻允许一个读操作和一个写操作，Close 可与二者并发执行。
// 记录传输失败或中断时，链路可能关闭。
type Link interface {
	// ReadRecord 返回一条归调用方所有的完整记录。数据流在记录边界正常结束时返回 io.EOF。
	ReadRecord(ctx context.Context) ([]byte, error)
	// WriteRecord 成功表示本地已接收完整记录，返回后调用方可复用 record。
	// 对端是否已接收消息需由会话层的 ACK 确认。
	WriteRecord(ctx context.Context, record []byte) error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	// Stats 返回本条物理链路的统计快照，可与读写并发调用。
	Stats() Stats
	// Close 中断阻塞中的读写，允许并发和重复调用。
	Close() error
}

// Listener 在单个端点接收物理链路，逻辑会话由上层握手建立。
type Listener interface {
	// Accept 等待下一条链路。取消 ctx 只中断本次等待，监听器仍可继续使用。
	Accept(ctx context.Context) (Link, error)
	// Addr 返回实际监听地址，端口设为 0 时可从这里获取分配的端口。
	Addr() net.Addr
	Close() error
}

// Driver 为一种 URL 协议提供监听和拨号能力。重拨、心跳和会话恢复由上层负责。
type Driver interface {
	// Scheme 返回用于注册和匹配端点的小写协议名。
	Scheme() string
	// Listen 在指定端点创建监听器，后续每次 Accept 使用独立的上下文。
	Listen(ctx context.Context, endpoint string) (Listener, error)
	// Dial 建立一条物理链路，成功返回后由调用方负责关闭。
	Dial(ctx context.Context, endpoint string) (Link, error)
}

// Stats 统计已完成收发的记录数和字节数，不含传输层成帧开销。
type Stats struct {
	RecordsIn    uint64 `json:"records_in"`
	RecordsOut   uint64 `json:"records_out"`
	BytesIn      uint64 `json:"bytes_in"`
	BytesOut     uint64 `json:"bytes_out"`
	MaxRecordIn  uint32 `json:"max_record_in"`  // 成功读取的最大单条记录长度，单位为字节
	MaxRecordOut uint32 `json:"max_record_out"` // 成功写出的最大单条记录长度，单位为字节
	ReadErrors   uint64 `json:"read_errors"`    // 读取失败次数，不含记录边界上的正常 EOF
	WriteErrors  uint64 `json:"write_errors"`
}

// LinkError 标明失败的读写操作，并保留底层错误。
type LinkError struct {
	Scheme string
	Op     string
	Err    error
}

func (e *LinkError) Error() string { return e.Scheme + " " + e.Op + ": " + e.Err.Error() }
func (e *LinkError) Unwrap() error { return e.Err }

func (e *LinkError) Temporary() bool {
	var temporary interface{ Temporary() bool }
	return errors.As(e.Err, &temporary) && temporary.Temporary()
}
