package client

import (
	"encoding/binary"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fakeBroker speaks just enough AMQP 0-9-1 to take a real amqp091-go connection
// through the handshake, open channels, declare a queue, register and withdraw
// a consumer, push a delivery to it, close a channel or the connection from the
// broker's side, and answer the client's own closes. It exists so the client's
// goroutines can be driven through their real code paths without a RabbitMQ.
//
// It serves one connection at a time, and accepts the next once the current
// one has gone, so a reconnect has somewhere to land.
type fakeBroker struct {
	t  *testing.T
	ln net.Listener

	mu        sync.Mutex
	conn      net.Conn
	consumers map[uint16]string // channel → consumer tag, on the current connection
	consumes  int               // basic.consume calls, across every connection

	// holdOpens, when set, holds the reply to every channel.open until release
	// is closed, and reports each held channel on opened.
	holdOpens bool
	opened    chan uint16
	release   chan struct{}

	// holdConsumes, when set, holds the reply to every basic.consume until
	// releaseConsumes is closed, and reports each held channel on consuming.
	holdConsumes    bool
	consuming       chan uint16
	releaseConsumes chan struct{}

	// ignoreCancels, when set, never answers basic.cancel, and reports each
	// one on cancels.
	ignoreCancels bool
	cancels       chan uint16

	// silent, when set, answers nothing at all, as a broker that has stopped
	// responding does not, while still reading what the client sends.
	silent bool

	// heartbeats, when set, negotiates a 10s heartbeat and sends heartbeat
	// frames every 100ms for as long as the connection lasts, silent or not.
	heartbeats bool
}

func newFakeBroker(t *testing.T) *fakeBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	b := &fakeBroker{
		t:       t,
		ln:      ln,
		opened:  make(chan uint16, 8),
		release: make(chan struct{}),

		consuming:       make(chan uint16, 8),
		releaseConsumes: make(chan struct{}),
		cancels:         make(chan uint16, 8),
	}
	t.Cleanup(func() { _ = ln.Close() })
	go b.serve()
	return b
}

func (b *fakeBroker) url() string { return "amqp://" + b.ln.Addr().String() + "/" }

func (b *fakeBroker) consumeCalls() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.consumes
}

func (b *fakeBroker) serve() {
	for {
		conn, err := b.ln.Accept()
		if err != nil {
			return
		}
		b.t.Cleanup(func() { _ = conn.Close() })
		b.handle(conn)
	}
}

func (b *fakeBroker) handle(conn net.Conn) {
	defer conn.Close()
	b.mu.Lock()
	b.conn = conn
	b.consumers = map[uint16]string{}
	heartbeat := uint16(0)
	if b.heartbeats {
		heartbeat = 10
		go b.heartbeat(conn)
	}
	b.mu.Unlock()

	if _, err := io.ReadFull(conn, make([]byte, 8)); err != nil { // protocol header
		return
	}
	b.send(0, method(10, 10, // connection.start
		[]byte{0, 9},     // version 0-9
		longstr(""),      // server properties: empty table
		longstr("PLAIN"), // mechanisms
		longstr("en_US"), // locales
	))
	for {
		ch, class, id, args, ok := readMethod(conn)
		if !ok {
			return
		}
		b.mu.Lock()
		silent := b.silent
		b.mu.Unlock()
		if silent {
			continue
		}
		switch {
		case class == 10 && id == 11: // connection.start-ok
			b.send(0, method(10, 30, u16(0), u32(131072), u16(heartbeat))) // tune
		case class == 10 && id == 40: // connection.open
			b.send(0, method(10, 41, shortstr("")))
		case class == 10 && id == 50: // connection.close from the client
			b.send(0, method(10, 51))
			return
		case class == 10 && id == 51: // connection.close-ok, after the broker's close
			return
		case class == 20 && id == 10: // channel.open
			b.mu.Lock()
			hold := b.holdOpens
			b.mu.Unlock()
			if !hold {
				b.send(ch, method(20, 11, longstr("")))
				continue
			}
			select {
			case b.opened <- ch:
			default:
			}
			go func() {
				<-b.release
				b.send(ch, method(20, 11, longstr("")))
			}()
		case class == 20 && id == 40: // channel.close from the client
			b.send(ch, method(20, 41))
		case class == 50 && id == 10: // queue.declare, active or passive
			b.send(ch, method(50, 11, shortstr("q"), u32(0), u32(0)))
		case class == 60 && id == 10: // basic.qos
			b.send(ch, method(60, 11))
		case class == 60 && id == 20: // basic.consume: reserved, queue, tag, ...
			queueLen := int(args[2])
			tag := readShortstr(args[2+1+queueLen:])
			b.mu.Lock()
			b.consumers[ch] = tag
			b.consumes++
			hold := b.holdConsumes
			b.mu.Unlock()
			if !hold {
				b.send(ch, method(60, 21, shortstr(tag)))
				continue
			}
			select {
			case b.consuming <- ch:
			default:
			}
			go func() {
				<-b.releaseConsumes
				b.send(ch, method(60, 21, shortstr(tag)))
			}()
		case class == 60 && id == 30: // basic.cancel: tag, no-wait
			b.mu.Lock()
			ignore := b.ignoreCancels
			b.mu.Unlock()
			if ignore {
				select {
				case b.cancels <- ch:
				default:
				}
				continue
			}
			b.send(ch, method(60, 31, shortstr(readShortstr(args))))
		}
	}
}

func (b *fakeBroker) heartbeat(conn net.Conn) {
	for range time.Tick(100 * time.Millisecond) {
		b.mu.Lock()
		_, err := conn.Write(frameOf(8, 0, nil))
		b.mu.Unlock()
		if err != nil {
			return
		}
	}
}

// closeChannel closes channel ch from the broker's side with code.
func (b *fakeBroker) closeChannel(ch uint16, code uint16) {
	b.send(ch, method(20, 40, u16(code), shortstr("test"), u16(0), u16(0)))
}

// closeConnection closes the connection from the broker's side with code.
func (b *fakeBroker) closeConnection(code uint16) {
	b.send(0, connectionClose(code, "test"))
}

// deliver pushes one message to the consumer registered on channel ch.
func (b *fakeBroker) deliver(ch uint16, routingKey, body string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	deliver := method(60, 60, // basic.deliver
		shortstr(b.consumers[ch]), u64(1), []byte{0}, shortstr(""), shortstr(routingKey))
	header := append(u16(60), u16(0)...) // class basic, weight
	header = append(header, u64(uint64(len(body)))...)
	header = append(header, u16(0)...) // no properties
	_, _ = b.conn.Write(append(append(
		frameOf(1, ch, deliver),
		frameOf(2, ch, header)...),
		frameOf(3, ch, []byte(body))...))
}

func (b *fakeBroker) send(ch uint16, payload []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.conn != nil {
		_, _ = b.conn.Write(frame(ch, payload))
	}
}

// readMethod reads frames until a method frame, returning its channel, class
// and method ids, and its arguments.
func readMethod(r io.Reader) (ch, class, id uint16, args []byte, ok bool) {
	for {
		header := make([]byte, 7)
		if _, err := io.ReadFull(r, header); err != nil {
			return 0, 0, 0, nil, false
		}
		body := make([]byte, binary.BigEndian.Uint32(header[3:])+1) // payload + frame end
		if _, err := io.ReadFull(r, body); err != nil {
			return 0, 0, 0, nil, false
		}
		if header[0] == 1 && len(body) >= 5 {
			return binary.BigEndian.Uint16(header[1:]), binary.BigEndian.Uint16(body),
				binary.BigEndian.Uint16(body[2:]), body[4 : len(body)-1], true
		}
	}
}

// connectionClose is a connection.close method with no failing class or method.
func connectionClose(code uint16, reason string) []byte {
	return method(10, 50, u16(code), shortstr(reason), u16(0), u16(0))
}

func method(class, id uint16, args ...[]byte) []byte {
	payload := append(u16(class), u16(id)...)
	for _, a := range args {
		payload = append(payload, a...)
	}
	return payload
}

// frame wraps a method payload in an AMQP method frame on channel ch.
func frame(ch uint16, payload []byte) []byte { return frameOf(1, ch, payload) }

// frameOf wraps payload in an AMQP frame of type typ (1 method, 2 content
// header, 3 content body) on channel ch.
func frameOf(typ byte, ch uint16, payload []byte) []byte {
	f := []byte{typ}
	f = binary.BigEndian.AppendUint16(f, ch)
	f = binary.BigEndian.AppendUint32(f, uint32(len(payload)))
	f = append(f, payload...)
	return append(f, 0xCE) // frame end
}

func u16(v uint16) []byte { return binary.BigEndian.AppendUint16(nil, v) }
func u32(v uint32) []byte { return binary.BigEndian.AppendUint32(nil, v) }
func u64(v uint64) []byte { return binary.BigEndian.AppendUint64(nil, v) }

func shortstr(s string) []byte { return append([]byte{byte(len(s))}, s...) }
func longstr(s string) []byte  { return append(u32(uint32(len(s))), s...) }

func readShortstr(b []byte) string { return string(b[1 : 1+int(b[0])]) }
