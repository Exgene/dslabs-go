package framework

import (
	"context"
	"sync"
)

// Monitor is a mutex with a condition variable whose waits can be cancelled
// with a context, similar to a Java object monitor (synchronized, wait and
// notifyAll). Client nodes embed a Monitor:
//
//	type PingClient struct {
//		framework.BaseNode
//		framework.Monitor
//		...
//	}
//
//	func (c *PingClient) GetResult(ctx context.Context) (framework.Result, error) {
//		c.Lock()
//		defer c.Unlock()
//		for c.pong == nil {
//			if err := c.Wait(ctx); err != nil {
//				return nil, err
//			}
//		}
//		return *c.pong, nil
//	}
//
// The framework locks a node's Monitor while running its Init and its message
// and timer handlers, so handlers must not lock it themselves.
//
// The zero Monitor is ready to use. Copies of a Monitor made by the framework
// are always unlocked and have no waiters.
type Monitor struct {
	mu      sync.Mutex
	waiters chan struct{}
}

// DSLabsSkipDeep marks Monitor as excluded from deep copies and hashing.
func (*Monitor) DSLabsSkipDeep() {}

// Lock acquires the monitor.
func (m *Monitor) Lock() { m.mu.Lock() }

// Unlock releases the monitor.
func (m *Monitor) Unlock() { m.mu.Unlock() }

// Wait atomically releases the monitor and waits until NotifyAll is called or
// ctx is done, then re-acquires the monitor. It returns ctx.Err() if ctx was
// done. The monitor must be held when calling Wait. As with any condition
// variable, callers should re-check their condition in a loop.
func (m *Monitor) Wait(ctx context.Context) error {
	if m.waiters == nil {
		m.waiters = make(chan struct{})
	}
	ch := m.waiters
	m.mu.Unlock()
	var err error
	select {
	case <-ch:
	case <-ctx.Done():
		err = ctx.Err()
	}
	m.mu.Lock()
	return err
}

// NotifyAll wakes up every goroutine waiting on the monitor. The monitor must
// be held when calling NotifyAll.
func (m *Monitor) NotifyAll() {
	if m.waiters != nil {
		close(m.waiters)
		m.waiters = nil
	}
}
