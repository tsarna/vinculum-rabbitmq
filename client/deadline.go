package client

import (
	"net"
	"sync"
	"time"
)

// deadlineConn is a connection's socket with a deadline that, once capped,
// nothing extends. amqp091-go's heartbeater pushes the read deadline back on
// every frame the broker sends, so without the cap a broker that heartbeats
// but never answers connection.close would outlast CloseDeadline.
type deadlineConn struct {
	net.Conn

	mu    sync.Mutex
	limit time.Time
}

// capAt sets the socket's deadline to t and keeps every later one at or before it.
func (c *deadlineConn) capAt(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.limit = t
	return c.Conn.SetDeadline(t)
}

func (c *deadlineConn) capped(t time.Time) time.Time {
	if !c.limit.IsZero() && (t.IsZero() || t.After(c.limit)) {
		return c.limit
	}
	return t
}

func (c *deadlineConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Conn.SetDeadline(c.capped(t))
}

func (c *deadlineConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Conn.SetReadDeadline(c.capped(t))
}

func (c *deadlineConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Conn.SetWriteDeadline(c.capped(t))
}
