package codec

import (
	"fmt"
	"reflect"
	"sync"

	"google.golang.org/protobuf/proto"

	pb "github.com/invokerw/we-net/proto"
)

// MessageFactory creates protobuf messages based on app msgID.
type MessageFactory struct {
	mu       sync.RWMutex
	msgTypes map[uint16]reflect.Type // msgID -> message type
}

// NewMessageFactory creates a factory with builtin app messages registered.
func NewMessageFactory() *MessageFactory {
	messageFactory := &MessageFactory{
		msgTypes: make(map[uint16]reflect.Type),
	}
	messageFactory.registerBuiltinMessages()
	return messageFactory
}

// 注册内置消息
func (messageFactory *MessageFactory) registerBuiltinMessages() {
	if err := messageFactory.Register(uint16(pb.AppMsgID_APP_GAME_DATA), &pb.GameData{}); err != nil {
		panic(fmt.Sprintf("register builtin game data: %v", err))
	}
}

// Register 注册消息类型
func (messageFactory *MessageFactory) Register(msgID uint16, msg proto.Message) error {
	messageFactory.mu.Lock()
	defer messageFactory.mu.Unlock()

	if msg == nil {
		return fmt.Errorf("message is nil")
	}

	t := reflect.TypeOf(msg)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}

	if _, ok := messageFactory.msgTypes[msgID]; ok {
		return fmt.Errorf("msgID:%d already registered", msgID)
	}

	messageFactory.msgTypes[msgID] = t
	return nil
}

// New creates a new protobuf message instance for the given msgID.
func (messageFactory *MessageFactory) New(msgID uint16) (proto.Message, error) {
	messageFactory.mu.RLock()
	t, ok := messageFactory.msgTypes[msgID]
	messageFactory.mu.RUnlock()

	if !ok {
		return nil, fmt.Errorf("msgID %d not registered", msgID)
	}

	return reflect.New(t).Interface().(proto.Message), nil
}
