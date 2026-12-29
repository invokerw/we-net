package session

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/invokerw/we-net/internal/codec"
	"github.com/invokerw/we-net/internal/protocol"
	"github.com/invokerw/we-net/internal/reliable"
	pb "github.com/invokerw/we-net/proto"
	"github.com/invokerw/we-net/session"
)

// SessionImpl 的入口方法持有 mu，业务回调在锁外执行。
// 读循环跟随物理连接，发送协程和可靠收发进度跟随会话。
type SessionImpl struct {
	mu      sync.Mutex
	writing chan struct{} // 普通发送和同步踢出共用一个写端

	id             uint64
	token          []byte
	messageFactory *codec.MessageFactory
	packetCodec    *codec.PacketCodec
	logger         *slog.Logger
	maxPlain       int
	client         bool
	sendSeq        *reliable.Sequence
	recvTracker    *reliable.RecvTracker
	sendBuffer     *reliable.SendBuffer

	conn           protocol.Link
	state          atomic.Int32
	userID         string // 仅服务端用于账号索引，登记后不变
	authData       any
	userData       any
	lastRecvTime   time.Time
	disconnectedAt time.Time

	onMessage    func(uint16, proto.Message) error
	onResume     func()
	onPacketSent func()
	onPacketRecv func()

	closeCh   chan struct{}
	closeOnce sync.Once
	sendCh    chan queuedPacket
}

// 记录入队时的连接，避免已出队的旧包在补发完成后又写到新连接。
type queuedPacket struct {
	conn   protocol.Link
	packet *codec.Packet
}

func NewSession(id uint64, conn protocol.Link, messageFactory *codec.MessageFactory, packetCodec *codec.PacketCodec, logger *slog.Logger) *SessionImpl {
	if logger == nil {
		logger = slog.Default()
	}
	if packetCodec == nil {
		panic("session packet codec is required")
	}
	s := &SessionImpl{
		id:             id,
		conn:           conn,
		messageFactory: messageFactory,
		packetCodec:    packetCodec,
		logger:         logger,
		maxPlain:       protocol.MaxPlain,
		sendSeq:        reliable.NewSequence(),
		recvTracker:    reliable.NewRecvTracker(),
		sendBuffer:     reliable.NewSendBuffer(reliable.DefaultBufferSize),
		lastRecvTime:   time.Now(),
		closeCh:        make(chan struct{}),
		sendCh:         make(chan queuedPacket, 2*reliable.DefaultBufferSize),
		writing:        make(chan struct{}, 1),
	}
	s.storeState(session.StateConnected)
	go s.sendLoop()
	return s
}

func NewClientSession(conn protocol.Link, hello *pb.ServerHello, ack *pb.SessionAuthAck) (*SessionImpl, error) {
	if !ack.Success {
		return nil, session.AuthDenied
	}
	if hello.ReconnectTimeoutMs > 0 && len(ack.SessionToken) == 0 {
		return nil, session.ProtocolError
	}
	c := codec.NewPacketCodec(codec.CompressionConfig{Enabled: hello.Compression == pb.CompressionType_COMPRESSION_LZ4})
	s := NewSession(0, conn, codec.NewMessageFactory(), c, nil)
	s.client = true
	s.maxPlain = int(hello.MaxPlainBytes)
	s.token = bytes.Clone(ack.SessionToken)
	s.authData = ack.UserData
	return s, nil
}

func (s *SessionImpl) ID() uint64 { return s.id }

func (s *SessionImpl) Token() []byte { return bytes.Clone(s.token) }

func (s *SessionImpl) AuthData() any { return s.authData }

func (s *SessionImpl) State() session.State        { return session.State(s.state.Load()) }
func (s *SessionImpl) storeState(st session.State) { s.state.Store(int32(st)) }

func (s *SessionImpl) Conn() protocol.Link {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conn
}

func (s *SessionImpl) LastSeq() uint32 { return s.recvTracker.LastSeq() }

// Send 在发号前检查协商的消息上限，断线期间仍保留未确认的 APP。
func (s *SessionImpl) Send(msg *pb.GameData) error {
	if msg == nil {
		return errors.New("session: nil GameData")
	}
	if proto.Size(msg) > s.maxPlain {
		return session.ErrTooLarge
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal message: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.State() == session.StateClosed {
		return session.ErrClosed
	}
	return s.sendAppPacket(uint16(pb.AppMsgID_APP_GAME_DATA), payload)
}

// Kickout 同步写出最后一帧，等待写端和写通知共用一个时限。
func (s *SessionImpl) Kickout(msg *pb.KickoutNotify) error {
	if s.client || msg == nil {
		return session.ProtocolError
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.State() == session.StateClosed {
		return session.ErrClosed
	}
	defer s.closeLocked()
	conn := s.conn
	if s.State() != session.StateConnected || conn == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	select {
	case s.writing <- struct{}{}:
		defer func() { <-s.writing }()
		return protocol.WriteControl(ctx, conn, pb.SessionMsgId_SESSION_KICKOUT, msg)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// HandlePacket 只接受当前连接的数据。先处理累计确认，再按消息类型分发。
func (s *SessionImpl) HandlePacket(conn protocol.Link, packet *codec.Packet) error {
	s.mu.Lock()
	if s.State() != session.StateConnected || s.conn != conn {
		s.mu.Unlock()
		return session.ErrClosed
	}
	s.lastRecvTime = time.Now()
	if packet.Ack > 0 {
		if _, err := s.sendBuffer.Ack(packet.Ack); err != nil {
			s.mu.Unlock()
			return fmt.Errorf("process ack=%d: %w", packet.Ack, err)
		}
	}
	var callback func() error
	var err error
	switch packet.Type {
	case pb.PacketType_PACKET_APP:
		callback, err = s.handleDataPacket(packet)
	case pb.PacketType_PACKET_ACK:
	case pb.PacketType_PACKET_HEARTBEAT:
		err = s.handleHeartbeatPacket(packet)
	case pb.PacketType_PACKET_SESSION:
		notify := new(pb.KickoutNotify)
		if s.client && packet.MsgID == uint16(pb.SessionMsgId_SESSION_KICKOUT) && proto.Unmarshal(packet.Payload, notify) == nil {
			err = &session.KickoutError{Notify: notify}
		} else {
			err = fmt.Errorf("unexpected session packet in data phase, msgID=%v", packet.MsgID)
		}
	default:
		err = fmt.Errorf("unexpected packet type=%v", packet.Type)
	}
	s.mu.Unlock()
	if err != nil {
		return fmt.Errorf("handle packet: %w", err)
	}
	if callback != nil {
		return callback()
	}
	return nil
}

func (s *SessionImpl) IsTimeout(timeout time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return time.Since(s.lastRecvTime) > timeout
}

func (s *SessionImpl) IsReconnectTimeout(timeout time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.disconnectedAt.IsZero() && time.Since(s.disconnectedAt) > timeout
}

// 复核扫描结果，避免误断刚收到心跳或刚恢复的连接。
func (s *SessionImpl) expire(state session.State, timeout time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.State() != state {
		return
	}
	if state == session.StateConnected && time.Since(s.lastRecvTime) > timeout {
		s.disconnectLocked()
	} else if state == session.StateDisconnected && time.Since(s.disconnectedAt) > timeout {
		s.closeLocked()
	}
}

func (s *SessionImpl) OnMessage(handler func(uint16, proto.Message) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onMessage = handler
}

func (s *SessionImpl) OnResume(handler func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onResume = handler
}

// SetPacketHooks 安装 APP 计数器，在登记会话前调用。
func (s *SessionImpl) SetPacketHooks(onSend, onRecv func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onPacketSent, s.onPacketRecv = onSend, onRecv
}

func (s *SessionImpl) SetUserData(data any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.userData = data
}

func (s *SessionImpl) GetUserData() any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.userData
}

func (s *SessionImpl) CloseChan() <-chan struct{} { return s.closeCh }

func (s *SessionImpl) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLocked()
}

// CloseConn 只在错误来自当前连接时终止会话。
func (s *SessionImpl) CloseConn(conn protocol.Link) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.State() == session.StateConnected && s.conn == conn {
		s.closeLocked()
	}
}

func (s *SessionImpl) closeLocked() {
	s.closeOnce.Do(func() {
		s.storeState(session.StateClosed)
		close(s.closeCh)
		if s.conn != nil {
			s.conn.Close()
		}
		s.drainSendCh()
		s.sendBuffer.Clear()
		s.logger.Debug("session closed")
	})
}

// Disconnect 保留会话等待重连。旧连接迟到的读写错误不能断开新连接。
func (s *SessionImpl) Disconnect(conn protocol.Link) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.State() == session.StateConnected && s.conn == conn {
		s.disconnectLocked()
	}
}

func (s *SessionImpl) disconnectLocked() {
	s.storeState(session.StateDisconnected)
	s.disconnectedAt = time.Now()
	if s.conn != nil {
		s.conn.Close()
	}
	s.logger.Debug("session disconnected")
}

// ResumeWithHandshake 提交恢复后立即在锁外调用 OnResume。
func (s *SessionImpl) ResumeWithHandshake(ctx context.Context, conn protocol.Link, peerReceived uint32, sendResponse func(uint32) error) (bool, error) {
	responseSent, onResume, err := s.CommitResume(ctx, conn, peerReceived, sendResponse)
	if onResume != nil {
		onResume()
	}
	return responseSent, err
}

// CommitResume 持锁写应答、补发并提交连接。成功时把本次回调交给调用方在释放握手名额后执行。
// peerReceived 是对端连续收到的最后一个 APP 序号。返回 true 表示已开始写成功应答，不能再写失败应答。
func (s *SessionImpl) CommitResume(ctx context.Context, conn protocol.Link, peerReceived uint32, sendResponse func(uint32) error) (bool, func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	responseSent, err := s.resume(ctx, conn, peerReceived, sendResponse)
	if err != nil {
		return responseSent, nil, err
	}
	return responseSent, s.onResume, nil
}

func (s *SessionImpl) sendLoop() {
	for {
		select {
		case item := <-s.sendCh:
			s.mu.Lock()
			connected := s.State() == session.StateConnected && s.conn != nil && s.conn == item.conn
			if !connected {
				s.mu.Unlock()
				continue
			}
			s.writing <- struct{}{}
			s.mu.Unlock()
			err := s.writePacket(context.Background(), item.conn, item.packet)
			<-s.writing
			if err != nil {
				s.Disconnect(item.conn)
			}
		case <-s.closeCh:
			return
		}
	}
}

func (s *SessionImpl) writePacket(ctx context.Context, conn protocol.Link, packet *codec.Packet) error {
	data, err := s.packetCodec.EncodePacket(packet)
	if err != nil {
		return err
	}
	return conn.WriteRecord(ctx, data)
}

func (s *SessionImpl) enqueue(packet *codec.Packet) error {
	select {
	case s.sendCh <- queuedPacket{s.conn, packet}:
		return nil
	default:
		return errors.New("session: send queue full")
	}
}

func (s *SessionImpl) sendAppPacket(msgID uint16, payload []byte) error {
	packet := codec.NewAppPacket(s.sendSeq.Next(), s.recvTracker.LastSeq(), msgID, payload)
	if err := s.sendBuffer.Push(packet); err != nil {
		s.closeLocked()
		return fmt.Errorf("push to send buffer: %w", err)
	}
	if err := s.enqueue(packet); err != nil {
		s.closeLocked()
		return err
	}
	if s.onPacketSent != nil {
		s.onPacketSent()
	}
	return nil
}

func (s *SessionImpl) SendHeartbeat() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.State() != session.StateConnected {
		return nil
	}
	payload, err := proto.Marshal(&pb.HeartbeatReq{ClientTimeMs: time.Now().UnixMilli()})
	if err != nil {
		return err
	}
	return s.enqueue(codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_REQ, s.recvTracker.LastSeq(), payload))
}

func (s *SessionImpl) sendHeartbeatResp(clientTimeMS int64) error {
	payload, err := proto.Marshal(&pb.HeartbeatResp{ClientTimeMs: clientTimeMS, ServerTimeMs: time.Now().UnixMilli()})
	if err != nil {
		return fmt.Errorf("marshal heartbeat response: %w", err)
	}
	return s.enqueue(codec.NewHeartbeatPacket(pb.HeartbeatMsgId_HEARTBEAT_RESP, s.recvTracker.LastSeq(), payload))
}

func (s *SessionImpl) handleDataPacket(packet *codec.Packet) (func() error, error) {
	if len(packet.Payload) > s.maxPlain {
		return nil, session.ErrTooLarge
	}
	if err := s.recvTracker.Receive(packet.Seq); err != nil {
		return nil, fmt.Errorf("receive seq=%d: %w", packet.Seq, err)
	}
	msg, err := s.messageFactory.New(packet.MsgID)
	if err != nil {
		return nil, fmt.Errorf("create msgID=%d: %w", packet.MsgID, err)
	}
	if err := proto.Unmarshal(packet.Payload, msg); err != nil {
		return nil, fmt.Errorf("decode msgID=%d: %w", packet.MsgID, err)
	}
	if s.onPacketRecv != nil {
		s.onPacketRecv()
	}
	if handler := s.onMessage; handler != nil {
		return func() error { return handler(packet.MsgID, msg) }, nil
	}
	return nil, nil
}

func (s *SessionImpl) handleHeartbeatPacket(packet *codec.Packet) error {
	if s.client {
		if packet.MsgID != uint16(pb.HeartbeatMsgId_HEARTBEAT_RESP) {
			return session.ProtocolError
		}
		return proto.Unmarshal(packet.Payload, new(pb.HeartbeatResp))
	}
	if packet.MsgID != uint16(pb.HeartbeatMsgId_HEARTBEAT_REQ) {
		return session.ProtocolError
	}
	req := new(pb.HeartbeatReq)
	if err := proto.Unmarshal(packet.Payload, req); err != nil {
		return fmt.Errorf("unmarshal heartbeat request: %w", err)
	}
	return s.sendHeartbeatResp(req.ClientTimeMs)
}

func (s *SessionImpl) resume(ctx context.Context, conn protocol.Link, peerReceived uint32, sendResponse func(uint32) error) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if s.State() == session.StateClosed {
		return false, session.SessionGone
	}
	if s.State() != session.StateDisconnected {
		return false, session.Busy
	}
	if !s.sendBuffer.CanResumeFrom(peerReceived) {
		return false, fmt.Errorf("%w: peerReceived=%d, bufferMin=%d, bufferMax=%d", session.CursorMismatch, peerReceived, s.sendBuffer.MinSeq(), s.sendBuffer.MaxSeq())
	}
	s.storeState(session.StateResuming)
	defer func() {
		if s.State() == session.StateResuming {
			s.storeState(session.StateDisconnected)
		}
	}()
	responseSent := sendResponse != nil
	if sendResponse != nil {
		if err := sendResponse(s.recvTracker.LastSeq()); err != nil {
			return responseSent, fmt.Errorf("resume handshake: %w", err)
		}
	}
	if err := s.resendUnacked(ctx, conn, peerReceived); err != nil {
		return responseSent, fmt.Errorf("resend unacked packets: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return responseSent, err
	}
	if _, err := s.sendBuffer.Ack(peerReceived); err != nil {
		return responseSent, fmt.Errorf("resume ack %d: %w", peerReceived, err)
	}
	s.drainSendCh()
	s.conn = conn
	s.lastRecvTime = time.Now()
	s.disconnectedAt = time.Time{}
	s.storeState(session.StateConnected)
	s.logger.Debug("session resumed")
	return responseSent, nil
}

func (s *SessionImpl) drainSendCh() {
	for {
		select {
		case <-s.sendCh:
		default:
			return
		}
	}
}

func (s *SessionImpl) resendUnacked(ctx context.Context, conn protocol.Link, afterSeq uint32) error {
	for _, packet := range s.sendBuffer.GetUnacked(afterSeq) {
		// 旧连接可能还在编码原包，补发仅刷新副本的 ACK。
		p := *packet
		p.Ack = s.recvTracker.LastSeq()
		if err := s.writePacket(ctx, conn, &p); err != nil {
			return fmt.Errorf("resend packet seq=%d: %w", p.Seq, err)
		}
	}
	return nil
}
