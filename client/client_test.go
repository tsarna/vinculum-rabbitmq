package client

import (
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bus "github.com/tsarna/vinculum-bus"
	"github.com/tsarna/vinculum-rabbitmq/receiver"
	"github.com/tsarna/vinculum-rabbitmq/sender"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestDefaultReconnectBackoff_ExponentialWithCap(t *testing.T) {
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 1 * time.Second},
		{1, 2 * time.Second},
		{2, 4 * time.Second},
		{3, 8 * time.Second},
		{4, 16 * time.Second},
		{5, 32 * time.Second},
		{6, 60 * time.Second}, // 64s capped at 60s
		{7, 60 * time.Second},
		{20, 60 * time.Second},
	}
	for _, tt := range tests {
		got := DefaultReconnectBackoff(tt.attempt)
		assert.Equal(t, tt.want, got, "attempt %d", tt.attempt)
	}
}

func TestNewClient_FillsDefaultBackoffWhenNil(t *testing.T) {
	c := NewClient(Config{ClientName: "x"})
	require.NotNil(t, c.cfg.ReconnectBackoff)
	// Should match the default.
	assert.Equal(t, DefaultReconnectBackoff(0), c.cfg.ReconnectBackoff(0))
	assert.Equal(t, DefaultReconnectBackoff(5), c.cfg.ReconnectBackoff(5))
}

func TestNewClient_KeepsCustomBackoff(t *testing.T) {
	custom := func(attempt int) time.Duration { return 7 * time.Millisecond }
	c := NewClient(Config{ClientName: "x", ReconnectBackoff: custom})
	assert.Equal(t, 7*time.Millisecond, c.cfg.ReconnectBackoff(0))
	assert.Equal(t, 7*time.Millisecond, c.cfg.ReconnectBackoff(99))
}

func TestStop_BeforeStartIsNoop(t *testing.T) {
	c := NewClient(Config{ClientName: "x", Brokers: []string{"amqp://localhost/"}})
	require.NoError(t, c.Stop())
	// Calling Stop a second time is still a no-op.
	require.NoError(t, c.Stop())
}

func TestStart_RejectsEmptyBrokers(t *testing.T) {
	c := NewClient(Config{ClientName: "x"})
	err := c.Start(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no brokers")
}

func TestStart_DoubleStartIsAnError(t *testing.T) {
	c := NewClient(Config{
		ClientName:        "x",
		Brokers:           []string{"amqp://127.0.0.1:1/"},
		ConnectionTimeout: 50 * time.Millisecond,
	})

	t.Cleanup(func() { _ = c.Stop() })

	// The first Start returns without waiting for a broker, and sets started.
	require.NoError(t, c.Start(context.Background()))

	// Second Start should report already-started, not launch a second loop.
	err := c.Start(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "already started")
}

func TestReconnectBackoff_Custom_CanReturnZero(t *testing.T) {
	// A zero backoff is allowed (rapid retry).
	zeroBackoff := func(int) time.Duration { return 0 }
	c := NewClient(Config{ClientName: "x", ReconnectBackoff: zeroBackoff})
	assert.Equal(t, time.Duration(0), c.cfg.ReconnectBackoff(0))
	assert.Equal(t, time.Duration(0), c.cfg.ReconnectBackoff(5))
}

// errBackoff records every backoff invocation so tests can introspect.
type backoffSpy struct {
	calls []int
}

func (b *backoffSpy) call(attempt int) time.Duration {
	b.calls = append(b.calls, attempt)
	return time.Millisecond
}

func TestReconnect_ContextCancelExitsBackoff(t *testing.T) {
	// We can't easily trigger a full reconnect cycle without a real broker,
	// but we can verify the inner reconnect loop respects ctx cancellation
	// during backoff sleep by driving it directly.
	spy := &backoffSpy{}
	c := NewClient(Config{
		ClientName:       "x",
		Brokers:          []string{"amqp://127.0.0.1:1/"},
		ReconnectBackoff: spy.call,
	})

	ctx, cancel := context.WithCancel(context.Background())
	// Cancel after a brief delay so the loop has a chance to make at least
	// one dial attempt and call into the backoff function.
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	conn, ok := c.connect(ctx, false)
	assert.Nil(t, conn)
	assert.False(t, ok)
	assert.NotEmpty(t, spy.calls, "backoff should have been consulted at least once")
}

// countingBackoff returns a near-zero delay and runs a hook after each call, so
// a test can end an otherwise unbounded loop deterministically rather than on a
// timer.
type countingBackoff struct {
	calls []int
	after func(call int)
}

func (b *countingBackoff) call(attempt int) time.Duration {
	b.calls = append(b.calls, attempt)
	if b.after != nil {
		b.after(len(b.calls))
	}
	return time.Millisecond
}

func TestReconnect_GivesUpAtMaxAttempts(t *testing.T) {
	spy := &countingBackoff{}
	c := NewClient(Config{
		ClientName:           "x",
		Brokers:              []string{"amqp://127.0.0.1:1/"},
		ReconnectBackoff:     spy.call,
		MaxReconnectAttempts: 3,
	})

	// No cancellation anywhere: the limit alone has to end the loop, which is
	// the whole point of the field.
	conn, ok := c.connect(context.Background(), false)
	assert.Nil(t, conn)
	assert.False(t, ok)

	// A limit of 3 dials the broker list three times, so the backoff is
	// consulted for attempts 0, 1 and 2 and the loop exits before a fourth dial.
	assert.Equal(t, []int{0, 1, 2}, spy.calls)
}

// Zero is the Go zero value of the field, so it has to keep meaning "forever" —
// otherwise adding the field would silently stop every existing client from
// reconnecting.
func TestReconnect_ZeroMaxAttemptsIsUnlimited(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	spy := &countingBackoff{after: func(call int) {
		if call == 6 {
			cancel() // well past any plausible small limit
		}
	}}
	c := NewClient(Config{
		ClientName:           "x",
		Brokers:              []string{"amqp://127.0.0.1:1/"},
		ReconnectBackoff:     spy.call,
		MaxReconnectAttempts: 0,
	})

	conn, ok := c.connect(ctx, false)
	assert.Nil(t, conn)
	assert.False(t, ok)
	assert.Equal(t, []int{0, 1, 2, 3, 4, 5}, spy.calls,
		"kept retrying until the context was cancelled")
}

// MaxReconnectAttempts bounds a repair, never the first connection. Config
// documents it as governing reconnection, and a broker that is not listening
// yet at process start is an ordinary situation rather than one to give up on —
// the host reports itself not-ready throughout, which is the honest thing to do
// and costs nothing to keep doing.
func TestConnect_InitialIgnoresMaxAttempts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	spy := &countingBackoff{after: func(call int) {
		if call == 6 {
			cancel() // well past the limit of 3 below
		}
	}}
	c := NewClient(Config{
		ClientName:           "x",
		Brokers:              []string{"amqp://127.0.0.1:1/"},
		ReconnectBackoff:     spy.call,
		MaxReconnectAttempts: 3,
	})

	conn, ok := c.connect(ctx, true)
	assert.Nil(t, conn)
	assert.False(t, ok)
	assert.Equal(t, []int{0, 1, 2, 3, 4, 5}, spy.calls,
		"the initial connection retries past the limit that bounds a reconnect")
}

func TestStart_MarksStartedWithoutConnecting(t *testing.T) {
	// A port nothing is listening on: the client is started and trying, but
	// has not connected and will not while this test runs.
	c := NewClient(Config{
		ClientName:        "x",
		Brokers:           []string{"amqp://127.0.0.1:1/"},
		ConnectionTimeout: 50 * time.Millisecond,
	})
	t.Cleanup(func() { _ = c.Stop() })

	require.False(t, c.started)
	require.NoError(t, c.Start(context.Background()),
		"an unreachable broker is not a Start failure; it is what the retry loop is for")
	assert.True(t, c.started)
	assert.False(t, c.IsConnected(), "connected must be false until a broker answers")
}

// The behaviour this restructure exists for. Start used to dial synchronously,
// so a caller could only learn the broker was down by blocking on it — and the
// reconnect watcher was spawned only after a first success, leaving the client
// dead for the life of the process.
func TestStart_DoesNotWaitForABroker(t *testing.T) {
	c := NewClient(Config{
		ClientName: "x",
		// Several unreachable brokers, so a synchronous implementation would
		// walk the whole list before returning.
		Brokers: []string{
			"amqp://127.0.0.1:1/",
			"amqp://127.0.0.1:2/",
			"amqp://127.0.0.1:3/",
		},
		ReconnectBackoff: func(int) time.Duration { return 10 * time.Millisecond },
	})
	t.Cleanup(func() { _ = c.Stop() })

	done := make(chan error, 1)
	go func() { done <- c.Start(context.Background()) }()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Start blocked on brokers that are not listening")
	}
}

// Start launching a *loop* is the whole fix, so this counts real TCP dials
// rather than trusting that a goroutine exists. The listener accepts and
// immediately closes, so every attempt gets a connection and then fails the
// AMQP handshake — which is what a broker that is up but not ready looks like,
// and exactly the case the old code turned into a permanent outage.
//
// Before the restructure this could not reach two: a failed first dial returned
// from Start, and the watcher that would have retried was spawned only after a
// success that never came.
func TestStart_KeepsDialingAfterTheFirstFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	dials := make(chan struct{}, 16)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.Close() // fail the handshake
			select {
			case dials <- struct{}{}:
			default:
			}
		}
	}()

	c := NewClient(Config{
		ClientName:       "x",
		Brokers:          []string{"amqp://" + ln.Addr().String() + "/"},
		ReconnectBackoff: func(int) time.Duration { return 5 * time.Millisecond },
	})
	t.Cleanup(func() { _ = c.Stop() })

	require.NoError(t, c.Start(context.Background()))

	for i := 1; i <= 3; i++ {
		select {
		case <-dials:
		case <-time.After(2 * time.Second):
			t.Fatalf("only saw %d dial(s); the connect loop is not retrying", i-1)
		}
	}
	assert.False(t, c.IsConnected(), "a closed connection is not a usable one")
}

// Stop has to end the connect loop as well as tear down. The loop is unbounded
// for an initial connection, so without this a client that never reached a
// broker would keep dialing for the life of the process.
func TestStop_EndsAConnectThatNeverSucceeded(t *testing.T) {
	c := NewClient(Config{
		ClientName:       "x",
		Brokers:          []string{"amqp://127.0.0.1:1/"},
		ReconnectBackoff: func(int) time.Duration { return 10 * time.Millisecond },
	})
	require.NoError(t, c.Start(context.Background()))

	// Let it get into the retry loop rather than catching it before it starts.
	time.Sleep(50 * time.Millisecond)

	done := make(chan struct{})
	go func() {
		_ = c.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Stop did not return promptly while the connect loop was running")
	}
}

// Configuration, not connectivity: the two things Start can still refuse.
func TestStart_RejectsAConfigurationItCannotUse(t *testing.T) {
	c := NewClient(Config{ClientName: "x"})
	assert.ErrorContains(t, c.Start(context.Background()), "no brokers configured")

	// And rejecting it must not leave state behind that makes Stop wait for a
	// goroutine no one launched.
	done := make(chan struct{})
	go func() {
		_ = c.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Stop hung after a Start that never launched anything")
	}

	c2 := NewClient(Config{ClientName: "x", Brokers: []string{"amqp://127.0.0.1:1/"}})
	t.Cleanup(func() { _ = c2.Stop() })
	require.NoError(t, c2.Start(context.Background()))
	assert.ErrorContains(t, c2.Start(context.Background()), "already started")
}

func TestRedactURL(t *testing.T) {
	tests := []struct {
		in, want string
	}{
		{"amqp://user:pass@host:5672/vhost", "amqp://host:5672/vhost"},
		{"amqps://broker.example.com:5671/", "amqps://broker.example.com:5671/"},
		{"amqp://broker:5672/", "amqp://broker:5672/"},
		// Invalid input falls back to raw.
		{"http://x", "http://x"},
	}
	for _, tt := range tests {
		got := redactURL(tt.in)
		assert.Equal(t, tt.want, got, "input %q", tt.in)
	}
}

// TestStart_ErrorIsWrappedNotShadowed is gone with the code path it checked.
// It asserted that Start's returned dial error wrapped the underlying network
// error; Start no longer dials, and the two errors it can still return are
// configuration failures with nothing beneath them to wrap.

// ─── channel-level recovery ──────────────────────────────────────────────────

func TestIsConnectionLevel(t *testing.T) {
	tests := []struct {
		name string
		code int
		want bool
	}{
		{"311 CONTENT_TOO_LARGE is channel-level", 311, false},
		{"312 NO_ROUTE is channel-level", 312, false},
		{"313 NO_CONSUMERS is channel-level", 313, false},
		{"403 ACCESS_REFUSED is channel-level", 403, false},
		{"404 NOT_FOUND is channel-level", 404, false},
		{"405 RESOURCE_LOCKED is channel-level", 405, false},
		{"406 PRECONDITION_FAILED is channel-level", 406, false},
		// Hard exceptions below 500. A forced close is the one a broker sends
		// when an operator closes the connection.
		{"320 CONNECTION_FORCED is connection-level", 320, true},
		{"402 INVALID_PATH is connection-level", 402, true},
		{"500 is connection-level", 500, true},
		{"501 FRAME_ERROR is connection-level", 501, true},
		{"504 CHANNEL_ERROR is connection-level (per AMQP)", 504, true},
		{"540 NOT_IMPLEMENTED is connection-level", 540, true},
		{"541 INTERNAL_ERROR is connection-level", 541, true},
		// Not an exception at all, so not a soft one either: a channel closed
		// with it is left to the reconnect loop rather than reopened. Brokers
		// close a channel on an error, so this is not expected on the wire.
		{"200 REPLY_SUCCESS is connection-level", 200, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, isConnectionLevel(serverError(t, tt.code)))
		})
	}

	t.Run("nil is conn-level", func(t *testing.T) {
		assert.True(t, isConnectionLevel(nil))
	})
}

// serverError builds the *amqp.Error the library delivers for a close the broker
// sent with code. The library's constructor is unexported, so this goes through
// the same public path it does: the error comes back from a failed dial against
// a fake broker that answers connection.start with connection.close.
//
// Building the struct literal here instead would set Recover by hand, and the
// test would then check this file's idea of which codes are soft rather than
// the library's.
func serverError(t *testing.T, code int) *amqp.Error {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		// Discard the protocol header, then close the connection with code.
		_, _ = io.ReadFull(conn, make([]byte, 8))
		_, _ = conn.Write(frame(0, connectionClose(uint16(code), "test")))
		_, _ = io.Copy(io.Discard, conn)
	}()

	_, err = amqp.DialConfig("amqp://"+ln.Addr().String()+"/", amqp.Config{Dial: amqp.DefaultDial(2 * time.Second)})
	var amqpErr *amqp.Error
	require.ErrorAs(t, err, &amqpErr)
	require.Equal(t, code, amqpErr.Code)
	return amqpErr
}

func TestRecoverSenderChannel_FailsWhenNotConnected(t *testing.T) {
	c := NewClient(Config{ClientName: "x"})
	// senders nil + not connected → should fail fast without panicking on
	// the senders slice index because we bail out before touching it.
	_, err := c.recoverSenderChannel(context.Background(), 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "connection is not currently established")
}

// Stop cancels the life context before it tears anything down, so a recovery
// that sees it cancelled opens no channel for the teardown to close.
func TestRecoverSenderChannel_GivesUpOnceStopping(t *testing.T) {
	c := NewClient(Config{ClientName: "x"})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.recoverSenderChannel(ctx, 0)
	require.ErrorIs(t, err, context.Canceled)
}

func TestRecoverReceiverChannel_FailsWhenNotConnected(t *testing.T) {
	c := NewClient(Config{ClientName: "x"})
	_, err := c.recoverReceiverChannel(context.Background(), 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "connection is not currently established")
}

// A channel recovery that lands after the drain must not put the receiver back
// to consuming. The receiver refuses on its own account, under its own lock,
// which is what makes that a guarantee; this is the client declining before it
// spends two round trips on a channel nothing will use — and reporting it as a
// decision rather than as a failure, since there is no reconnect coming.
func TestRecoverReceiverChannel_DeclinesAfterADrain(t *testing.T) {
	c := NewClient(Config{ClientName: "x"})
	c.receivers = []*receiver.RMQReceiver{mustReceiver(t)}

	// Connected, so the check under test is the one that answers.
	c.mu.Lock()
	c.connected = true
	c.conn = &amqp.Connection{}
	c.mu.Unlock()

	require.NoError(t, c.Drain(context.Background()),
		"draining a client whose receivers never started is a clean no-op")

	_, err := c.recoverReceiverChannel(context.Background(), 0)
	require.Error(t, err)
	assert.ErrorIs(t, err, errDrained,
		"a decline must be distinguishable from a recovery that failed")
}

// The other direction — that a client which was never drained still recovers —
// is not tested here and cannot cheaply be: everything past the check calls
// conn.Channel(), and the package has no connection fake. What stands in for it
// is that a client is only drained by Drain or Stop, asserted below, and that
// nothing else in this file drains.

// Stop implies the drain, so a recovery racing a plain Stop is declined too
// rather than reopening a channel the teardown is about to close.
func TestStopMarksTheClientDrained(t *testing.T) {
	c := NewClient(Config{ClientName: "x"})
	require.NoError(t, c.Stop())
	assert.True(t, c.isDrained())
}

// A broker closes a connection an operator forced shut with 320, below the 500s,
// and every channel on it reports that close to its watcher. The watchers must
// leave it to the reconnect loop: a channel recovery on the dead connection
// cannot succeed, logs its failure, and can outlive Stop to do so.
func TestForcedConnectionCloseIsLeftToTheReconnectLoop(t *testing.T) {
	broker := newFakeBroker(t)
	core, logs := observer.New(zap.InfoLevel)

	s, err := sender.NewSender().WithClientName("x").Build()
	require.NoError(t, err)
	c := NewClient(Config{
		ClientName:        "x",
		Brokers:           []string{broker.url()},
		Logger:            zap.New(core),
		ConnectionTimeout: 100 * time.Millisecond,
		ReconnectBackoff:  func(int) time.Duration { return 10 * time.Millisecond },
	})
	c.AddSender(s)
	require.NoError(t, c.Start(context.Background()))
	t.Cleanup(func() { _ = c.Stop() })
	require.Eventually(t, c.IsConnected, 2*time.Second, 5*time.Millisecond)

	broker.closeConnection(amqp.ConnectionForced)
	require.Eventually(t, func() bool {
		return logs.FilterMessageSnippet("rabbitmq client: sender channel closed").Len() > 0
	}, 2*time.Second, 5*time.Millisecond, "the sender's watcher never saw the close")

	assert.Equal(t, 1, logs.FilterMessage(
		"rabbitmq client: sender channel closed (connection-level); deferring to reconnect").Len())
	assert.Zero(t, logs.FilterMessage("rabbitmq client: sender channel closed; attempting recovery").Len(),
		"a forced connection close was treated as a channel error")
}

func mustReceiver(t *testing.T) *receiver.RMQReceiver {
	t.Helper()
	r, err := receiver.NewReceiver().
		WithQueue("q").
		WithSubscriber(&noopSubscriber{}).
		Build()
	require.NoError(t, err)
	return r
}

type noopSubscriber struct{ bus.BaseSubscriber }

func (noopSubscriber) OnEvent(context.Context, string, any, map[string]string) error { return nil }

// ─── on_connect / on_disconnect lifecycle ───────────────────────────────────

// hookCounter records hook invocations for assertions.
type hookCounter struct {
	connects    int
	disconnects int
}

func newHookCounter() (*hookCounter, func(context.Context), func(context.Context)) {
	hc := &hookCounter{}
	return hc,
		func(context.Context) { hc.connects++ },
		func(context.Context) { hc.disconnects++ }
}

func TestLifecycle_HooksNotFiredBeforeStart(t *testing.T) {
	hc, onC, onD := newHookCounter()
	_ = NewClient(Config{
		ClientName:   "x",
		Brokers:      []string{"amqp://127.0.0.1:1/"},
		OnConnect:    onC,
		OnDisconnect: onD,
	})
	assert.Equal(t, 0, hc.connects)
	assert.Equal(t, 0, hc.disconnects)
}

// The hooks describe transitions of a connection, so a client that never had
// one must fire neither — however long it spends trying. The contract survives
// the restructure unchanged; only the way the failure is reached has moved,
// from a returned error to a retry loop that has not succeeded yet.
func TestLifecycle_HooksNotFiredWithoutAConnection(t *testing.T) {
	hc, onC, onD := newHookCounter()
	c := NewClient(Config{
		ClientName:        "x",
		Brokers:           []string{"amqp://127.0.0.1:1/"},
		ConnectionTimeout: 50 * time.Millisecond,
		ReconnectBackoff:  func(int) time.Duration { return 10 * time.Millisecond },
		OnConnect:         onC,
		OnDisconnect:      onD,
	})
	require.NoError(t, c.Start(context.Background()))

	// Long enough for several failed attempts, so this is "never fired", not
	// "not fired yet".
	time.Sleep(100 * time.Millisecond)

	assert.Equal(t, 0, hc.connects, "OnConnect must not fire without a connection")
	assert.Equal(t, 0, hc.disconnects, "OnDisconnect must not fire without a connection")

	// And a follow-up Stop must not fire it either.
	require.NoError(t, c.Stop())
	assert.Equal(t, 0, hc.disconnects)
}

func TestLifecycle_HandleDisconnectFiresOnceWhenConnected(t *testing.T) {
	hc, _, onD := newHookCounter()
	c := NewClient(Config{ClientName: "x", OnDisconnect: onD})

	// Simulate a successful Start by flipping connected=true.
	c.mu.Lock()
	c.connected = true
	c.mu.Unlock()

	c.handleDisconnect(context.Background())
	assert.Equal(t, 1, hc.disconnects)

	c.mu.Lock()
	assert.False(t, c.connected, "handleDisconnect must clear the connected flag")
	c.mu.Unlock()
}

func TestLifecycle_HandleDisconnect_DoesNotFireWhenNotConnected(t *testing.T) {
	hc, _, onD := newHookCounter()
	c := NewClient(Config{ClientName: "x", OnDisconnect: onD})

	// Not flipped to connected → handleDisconnect is a no-op for the hook.
	c.handleDisconnect(context.Background())
	assert.Equal(t, 0, hc.disconnects)
}

func TestLifecycle_StopAfterHandleDisconnect_DoesNotDoubleFire(t *testing.T) {
	hc, _, onD := newHookCounter()
	c := NewClient(Config{
		ClientName:   "x",
		Brokers:      []string{"amqp://127.0.0.1:1/"},
		OnDisconnect: onD,
	})

	// Simulate the connection-dropped path: client was connected, then the
	// watch goroutine ran handleDisconnect.
	c.mu.Lock()
	c.connected = true
	c.started = true
	c.mu.Unlock()
	c.handleDisconnect(context.Background())
	require.Equal(t, 1, hc.disconnects)

	// A subsequent graceful Stop must not fire OnDisconnect a second time.
	require.NoError(t, c.Stop())
	assert.Equal(t, 1, hc.disconnects, "OnDisconnect must fire exactly once across the disconnect-then-Stop sequence")
}

func TestLifecycle_StopWhileConnectedFiresOnDisconnect(t *testing.T) {
	hc, _, onD := newHookCounter()
	c := NewClient(Config{
		ClientName:   "x",
		Brokers:      []string{"amqp://127.0.0.1:1/"},
		OnDisconnect: onD,
	})

	// Simulate a healthy connected state: started=true, connected=true.
	// No real conn or reconnect goroutine, so Stop just runs the
	// teardown path.
	c.mu.Lock()
	c.started = true
	c.connected = true
	c.mu.Unlock()

	require.NoError(t, c.Stop())
	assert.Equal(t, 1, hc.disconnects, "Stop on a connected client must fire OnDisconnect once")
}

func TestLifecycle_NilHooksAreSafe(t *testing.T) {
	// Build a client with no hooks; the same paths must not panic.
	c := NewClient(Config{ClientName: "x"})
	c.mu.Lock()
	c.connected = true
	c.started = true
	c.mu.Unlock()

	require.NotPanics(t, func() { c.handleDisconnect(context.Background()) })
	require.NotPanics(t, func() { _ = c.Stop() })
}

// A sender watcher that is part-way through a channel recovery when Stop
// cancels the life context still finishes it, and logs as it goes. Stop must
// wait for that: a host's logger may be gone once Stop returns, and under
// zaptest it is the test's *testing.T, which made this a -race failure (#12).
//
// The watcher is held inside its first recovery log line, so it is still in
// the recovery path when Stop runs whatever the scheduling.
func TestStopWaitsForASenderChannelRecovery(t *testing.T) {
	broker := newFakeBroker(t)
	core, logs := observer.New(zap.InfoLevel)

	inRecovery := make(chan struct{})
	release := make(chan struct{})
	var stopped atomic.Bool
	var loggedAfterStop atomic.Value
	var holdOnce sync.Once
	hook := zap.Hooks(func(e zapcore.Entry) error {
		if stopped.Load() {
			loggedAfterStop.CompareAndSwap(nil, e.Message)
		}
		if e.Message == "rabbitmq client: sender channel closed; attempting recovery" {
			holdOnce.Do(func() {
				close(inRecovery)
				<-release
			})
		}
		return nil
	})

	s, err := sender.NewSender().WithClientName("x").Build()
	require.NoError(t, err)
	c := NewClient(Config{
		ClientName:        "x",
		Brokers:           []string{broker.url()},
		Logger:            zap.New(core, hook),
		ConnectionTimeout: 100 * time.Millisecond,
		ReconnectBackoff:  func(int) time.Duration { return 10 * time.Millisecond },
	})
	c.AddSender(s)
	require.NoError(t, c.Start(context.Background()))
	t.Cleanup(func() { _ = c.Stop() })
	require.Eventually(t, c.IsConnected, 2*time.Second, 5*time.Millisecond)

	broker.closeChannel(1, amqp.PreconditionFailed) // the sender's channel
	select {
	case <-inRecovery:
	case <-time.After(2 * time.Second):
		t.Fatal("the sender's watcher never started a recovery")
	}

	stopDone := make(chan struct{})
	go func() {
		_ = c.Stop()
		stopped.Store(true)
		close(stopDone)
	}()
	// Long enough for an unjoined Stop to have returned: with the watcher held,
	// nothing else is left for it to wait on.
	select {
	case <-stopDone:
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not return once the recovery was released")
	}

	// The watcher, if Stop left it running, logs its recovery's outcome next.
	time.Sleep(100 * time.Millisecond)
	assert.Nil(t, loggedAfterStop.Load(), "a sender watcher logged after Stop returned")
	assert.Zero(t, logs.FilterMessageSnippet("sender channel recovery failed").Len(),
		"a recovery cut short by Stop was reported as a failure")
}

// A watcher can start running after its channel has already closed. A channel
// that has closed answers NotifyClose by closing the listener with no error,
// which the watcher reads as an orderly close, so a watcher that armed its own
// listener returned without recovering or logging and left the channel dead.
// The listener is armed when the channel is opened, and a watcher started late
// still gets the close.
func TestALateWatcherStillRecoversItsChannel(t *testing.T) {
	broker := newFakeBroker(t)
	core, logs := observer.New(zap.InfoLevel)

	conn, err := amqp.DialConfig(broker.url(), amqp.Config{Dial: amqp.DefaultDial(2 * time.Second)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ch, err := conn.Channel()
	require.NoError(t, err)
	closes := notifyClose(ch)

	s, err := sender.NewSender().WithClientName("x").Build()
	require.NoError(t, err)
	c := NewClient(Config{ClientName: "x", Logger: zap.New(core)})
	c.AddSender(s)
	c.mu.Lock()
	c.conn = conn
	c.connected = true
	c.mu.Unlock()

	broker.closeChannel(1, amqp.PreconditionFailed)
	require.Eventually(t, ch.IsClosed, 2*time.Second, 5*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	watched := make(chan struct{})
	go func() {
		c.watchSenderChannel(ctx, 0, closes)
		close(watched)
	}()
	t.Cleanup(func() {
		cancel()
		<-watched
	})

	require.Eventually(t, func() bool {
		return logs.FilterMessage("rabbitmq client: sender channel recovered").Len() > 0
	}, 2*time.Second, 5*time.Millisecond, "a close that landed before the watcher ran was never recovered")
}

// Stop cancels the life context, and a receiver recovery that sees it
// cancelled gives up before it opens anything — here, before it reaches a
// connection that would fail the test if it were used.
func TestRecoverReceiverChannel_GivesUpOnceStopping(t *testing.T) {
	c := NewClient(Config{ClientName: "x"})
	c.receivers = []*receiver.RMQReceiver{mustReceiver(t)}
	c.mu.Lock()
	c.connected = true
	c.conn = &amqp.Connection{}
	c.mu.Unlock()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.recoverReceiverChannel(ctx, 0)
	require.ErrorIs(t, err, context.Canceled)
}

// stuckSubscriber takes a delivery and does not return until released,
// ignoring its context the way a stuck action would.
type stuckSubscriber struct {
	bus.BaseSubscriber
	entered chan struct{}
	release chan struct{}
}

func newStuckSubscriber(t *testing.T) *stuckSubscriber {
	s := &stuckSubscriber{entered: make(chan struct{}, 1), release: make(chan struct{})}
	t.Cleanup(func() { close(s.release) })
	return s
}

func (s *stuckSubscriber) OnEvent(context.Context, string, any, map[string]string) error {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-s.release
	return nil
}

// receiverClient starts a client with one receiver on a fake broker, and
// returns once it is connected with a delivery stuck in sub.
func receiverClient(t *testing.T, broker *fakeBroker, logger *zap.Logger, sub bus.Subscriber) *Client {
	t.Helper()
	r, err := receiver.NewReceiver().WithClientName("x").WithQueue("q").WithSubscriber(sub).Build()
	require.NoError(t, err)
	c := NewClient(Config{
		ClientName:        "x",
		Brokers:           []string{broker.url()},
		Logger:            logger,
		ConnectionTimeout: time.Second,
		ReconnectBackoff:  func(int) time.Duration { return 10 * time.Millisecond },
	})
	c.AddReceiver(r)
	require.NoError(t, c.Start(context.Background()))
	t.Cleanup(func() { _ = c.Stop() })
	require.Eventually(t, c.IsConnected, 2*time.Second, 5*time.Millisecond)
	return c
}

// stopReturns runs c.Stop and fails the test if it has not returned by limit.
func stopReturns(t *testing.T, c *Client, limit time.Duration) {
	t.Helper()
	stopped := make(chan struct{})
	go func() {
		_ = c.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(limit):
		t.Fatal("Stop hung")
	}
}

// A receiver watcher that is part-way through a channel recovery when Stop
// cancels the life context finishes it, and logs as it goes. Stop must wait for
// it, as it waits for a sender watcher (#12): a host's logger may be gone once
// Stop returns.
//
// The watcher is held inside its first recovery log line, so it is still in
// the recovery path when Stop runs whatever the scheduling.
func TestStopWaitsForAReceiverChannelRecovery(t *testing.T) {
	broker := newFakeBroker(t)
	core, _ := observer.New(zap.InfoLevel)

	inRecovery := make(chan struct{})
	release := make(chan struct{})
	var stopped atomic.Bool
	var loggedAfterStop atomic.Value
	var holdOnce sync.Once
	hook := zap.Hooks(func(e zapcore.Entry) error {
		if stopped.Load() {
			loggedAfterStop.CompareAndSwap(nil, e.Message)
		}
		if e.Message == "rabbitmq client: receiver channel closed; attempting recovery" {
			holdOnce.Do(func() {
				close(inRecovery)
				<-release
			})
		}
		return nil
	})
	c := receiverClient(t, broker, zap.New(core, hook), &noopSubscriber{})

	broker.closeChannel(1, amqp.PreconditionFailed) // the receiver's channel
	select {
	case <-inRecovery:
	case <-time.After(2 * time.Second):
		t.Fatal("the receiver's watcher never started a recovery")
	}

	stopDone := make(chan struct{})
	go func() {
		_ = c.Stop()
		stopped.Store(true)
		close(stopDone)
	}()
	select {
	case <-stopDone:
		t.Fatal("Stop returned with a receiver watcher still inside its recovery")
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop did not return once the recovery was released")
	}
	assert.Nil(t, loggedAfterStop.Load(), "a receiver watcher logged after Stop returned")
}

// A stuck action must not be able to hang shutdown through either goroutine
// Stop joins. Both the channel watcher's recovery and the reconnect loop stop
// the receiver on their own goroutine, and that Stop waits on the delivery. A
// delivery that never returns is exactly what makes a broker close the channel
// (consumer_timeout, 406), and a forced close (320) can land at any time. A
// shutdown's Drain has to notice the delivery and time out on it rather than
// report a clean drain, and Stop has to return once it has.
//
// Which of the drain and the receiver Stop reaches the loop first does not
// matter: either way the other finds it and waits under the drain's deadline.
func TestStopDoesNotHangBehindAStopWaitingOnAStuckDelivery(t *testing.T) {
	tests := []struct {
		name  string
		close func(*fakeBroker)
		log   string
	}{
		{
			name:  "channel recovery",
			close: func(b *fakeBroker) { b.closeChannel(1, amqp.PreconditionFailed) },
			log:   "rabbitmq client: receiver channel closed; attempting recovery",
		},
		{
			name:  "reconnect",
			close: func(b *fakeBroker) { b.closeConnection(amqp.ConnectionForced) },
			log:   "rabbitmq client: connection closed; reconnecting",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			broker := newFakeBroker(t)
			core, logs := observer.New(zap.InfoLevel)
			stuck := newStuckSubscriber(t)
			c := receiverClient(t, broker, zap.New(core), stuck)

			broker.deliver(1, "a.b", "stuck")
			select {
			case <-stuck.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("the delivery never reached the subscriber")
			}

			tt.close(broker)
			require.Eventually(t, func() bool { return logs.FilterMessage(tt.log).Len() == 1 },
				2*time.Second, 5*time.Millisecond)

			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			assert.ErrorIs(t, c.Drain(ctx), context.DeadlineExceeded,
				"the drain reported success with a delivery still running")

			stopReturns(t, c, 3*time.Second)
		})
	}
}

// A channel recovery is waiting on a stuck delivery when the connection drops.
// The reconnect loop's Stop has to wait on the same loop rather than return at
// once: otherwise the reconnect registers a second consumer while the first
// loop is alive, a shutdown's Drain drains only the idle new one and reports
// success, and the Stop joining the recovery hangs on the old one.
func TestAReconnectDoesNotStartASecondLoopBehindAStuckRecovery(t *testing.T) {
	broker := newFakeBroker(t)
	core, logs := observer.New(zap.InfoLevel)
	stuck := newStuckSubscriber(t)
	c := receiverClient(t, broker, zap.New(core), stuck)
	require.Equal(t, 1, broker.consumeCalls())

	broker.deliver(1, "a.b", "stuck")
	select {
	case <-stuck.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("the delivery never reached the subscriber")
	}

	broker.closeChannel(1, amqp.PreconditionFailed)
	require.Eventually(t, func() bool {
		return logs.FilterMessage("rabbitmq client: receiver channel closed; attempting recovery").Len() == 1
	}, 2*time.Second, 5*time.Millisecond)
	broker.closeConnection(amqp.ConnectionForced)
	require.Eventually(t, func() bool {
		return logs.FilterMessage("rabbitmq client: connection closed; reconnecting").Len() == 1
	}, 2*time.Second, 5*time.Millisecond)

	// An absence, so it is polled rather than sampled once, and the poll starts
	// after the event that would raise the value: the log above is written
	// before the reconnect stops its receivers, and a reconnect that did not
	// wait for the stuck loop would go on to dial, declare and consume — with a
	// 10ms backoff and a fake broker that answers at once, many times over
	// inside this window. Sampling after a sleep passes for a reconnect that is
	// merely slow.
	assert.Never(t, func() bool { return broker.consumeCalls() != 1 },
		500*time.Millisecond, 5*time.Millisecond,
		"a second consumer was registered while the first loop was still delivering")

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	assert.ErrorIs(t, c.Drain(ctx), context.DeadlineExceeded,
		"the drain reported success with a delivery still running")

	stopReturns(t, c, 3*time.Second)
	assert.Equal(t, 1, broker.consumeCalls(), "the reconnect consumed again after the drain")
}

// closeTimeoutClient starts a client with one receiver on broker, with
// closeTimeout as its CloseTimeout, without waiting for it to connect.
func closeTimeoutClient(t *testing.T, broker *fakeBroker, closeTimeout time.Duration) *Client {
	t.Helper()
	r, err := receiver.NewReceiver().WithClientName("x").WithQueue("q").WithSubscriber(&noopSubscriber{}).Build()
	require.NoError(t, err)
	c := NewClient(Config{
		ClientName:        "x",
		Brokers:           []string{broker.url()},
		Logger:            zap.NewNop(),
		ConnectionTimeout: time.Second,
		CloseTimeout:      closeTimeout,
		ReconnectBackoff:  func(int) time.Duration { return 10 * time.Millisecond },
	})
	c.AddReceiver(r)
	require.NoError(t, c.Start(context.Background()))
	t.Cleanup(func() { _ = c.Stop() })
	return c
}

// awaitSignal fails the test unless ch receives within two seconds.
func awaitSignal(t *testing.T, ch <-chan uint16, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal(what)
	}
}

// A drain that lands while the connect path's Start is registering the consumer
// makes Start withdraw it again. Stop waits for the connect goroutine before it
// closes the connection, so a basic.cancel the broker never answers must give
// up on the life context Stop cancels first (#19). The close timeout is long
// enough that only that answers inside the limit.
func TestStopDoesNotWaitOnARefusedStartsCancel(t *testing.T) {
	broker := newFakeBroker(t)
	broker.mu.Lock()
	broker.holdConsumes = true
	broker.ignoreCancels = true
	broker.mu.Unlock()
	c := closeTimeoutClient(t, broker, 10*time.Second)

	awaitSignal(t, broker.consuming, "the receiver never registered its consumer")
	require.NoError(t, c.Drain(context.Background()), "nothing was consuming yet, so the drain is clean")
	close(broker.releaseConsumes)
	awaitSignal(t, broker.cancels, "the refused Start never withdrew its consumer")

	stopReturns(t, c, 2*time.Second)
}

// Against a broker that has stopped answering, Stop's closes are bounded by the
// close timeout. Each channel.close and the connection.close wait for a reply,
// and the fake broker sends no heartbeats, so nothing else would end them.
func TestStopIsBoundedAgainstASilentBroker(t *testing.T) {
	broker := newFakeBroker(t)
	c := closeTimeoutClient(t, broker, 200*time.Millisecond)
	require.Eventually(t, c.IsConnected, 2*time.Second, 5*time.Millisecond)

	broker.mu.Lock()
	broker.silent = true
	broker.mu.Unlock()

	stopReturns(t, c, 2*time.Second)
}

// A broker that has stopped answering but still heartbeats pushes amqp091-go's
// read deadline back with every heartbeat. Without a deadline those cannot
// extend, Stop waits past the close timeout until the client's own next
// heartbeat fails to write, up to half the heartbeat interval later.
func TestStopIsBoundedAgainstABrokerThatOnlyHeartbeats(t *testing.T) {
	broker := newFakeBroker(t)
	broker.mu.Lock()
	broker.heartbeats = true
	broker.mu.Unlock()
	c := closeTimeoutClient(t, broker, 200*time.Millisecond)
	require.Eventually(t, c.IsConnected, 2*time.Second, 5*time.Millisecond)

	broker.mu.Lock()
	broker.silent = true
	broker.mu.Unlock()

	stopReturns(t, c, 2*time.Second)
}

// A Stop that lands while the connect path is waiting on the broker mid-setup
// cannot wait for that setup forever: once the close timeout has passed, the
// connection is closed under it.
func TestStopIsBoundedBehindASetupTheBrokerNeverAnswers(t *testing.T) {
	broker := newFakeBroker(t)
	broker.mu.Lock()
	broker.holdConsumes = true
	broker.mu.Unlock()
	c := closeTimeoutClient(t, broker, 200*time.Millisecond)

	awaitSignal(t, broker.consuming, "the receiver never registered its consumer")
	stopReturns(t, c, 2*time.Second)
}

// A Stop that lands during an ordinary setup lets it finish rather than closing
// the connection under it.
func TestStopLetsASetupInProgressFinish(t *testing.T) {
	broker := newFakeBroker(t)
	broker.mu.Lock()
	broker.holdConsumes = true
	broker.mu.Unlock()
	core, logs := observer.New(zap.WarnLevel)
	r, err := receiver.NewReceiver().WithClientName("x").WithQueue("q").WithSubscriber(&noopSubscriber{}).Build()
	require.NoError(t, err)
	c := NewClient(Config{
		ClientName:        "x",
		Brokers:           []string{broker.url()},
		Logger:            zap.New(core),
		ConnectionTimeout: time.Second,
		CloseTimeout:      10 * time.Second,
		ReconnectBackoff:  func(int) time.Duration { return 10 * time.Millisecond },
	})
	c.AddReceiver(r)
	require.NoError(t, c.Start(context.Background()))

	awaitSignal(t, broker.consuming, "the receiver never registered its consumer")
	time.AfterFunc(100*time.Millisecond, func() { close(broker.releaseConsumes) })
	stopReturns(t, c, 2*time.Second)
	assert.Zero(t, logs.FilterMessage("rabbitmq client: setup channels failed").Len(),
		"the setup was abandoned although the broker answered")
}
