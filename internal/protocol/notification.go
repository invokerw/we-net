package protocol

// notification 向观察到同一队列状态的所有等待者广播变更。
// 等待条件和通知通道由队列所属对象的同一把互斥锁保护。
type notification chan struct{}

// watch 在检查等待条件的同一把锁下订阅，避免检查和开始等待之间漏掉通知。
func (n *notification) watch() <-chan struct{} {
	if *n == nil {
		*n = make(chan struct{})
	}
	return *n
}

// wake 关闭当前通道并清空引用。下一轮 watch 会创建新通道。
func (n *notification) wake() {
	if *n != nil {
		close(*n)
		*n = nil
	}
}
