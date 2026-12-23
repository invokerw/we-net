package protocol

import "sync"

// Changes 合并同一会话的多次状态变化。持有 Engine.mu 时即可标记变化，
// 无需调用消费方或等待其读取快照。
type Changes struct {
	mu      sync.Mutex
	pending map[*Engine]struct{} // 自上次 Take 以来状态发生过变化的会话
	wake    chan struct{}        // 只提示有变化，具体会话由 Take 取出
}

// NewChanges 创建供多个会话共享的状态变更集合。
func NewChanges() *Changes { return &Changes{wake: make(chan struct{}, 1)} }

func (c *Changes) mark(e *Engine) {
	c.mu.Lock()
	if c.pending == nil {
		c.pending = make(map[*Engine]struct{})
	}
	c.pending[e] = struct{}{}
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// Wake 返回变更通知通道。多次变更可合并为一次通知，唤醒后应处理整批变更。
func (c *Changes) Wake() <-chan struct{} { return c.wake }

// Take 取走当前的变更集合。须等此方法返回后再读取 Engine.Status。
func (c *Changes) Take() map[*Engine]struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	pending := c.pending
	c.pending = nil
	return pending
}

// Forget 在引擎退出时清除最后的变更标记。
func (c *Changes) Forget(e *Engine) {
	c.mu.Lock()
	delete(c.pending, e)
	c.mu.Unlock()
}
