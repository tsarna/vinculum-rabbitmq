package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	bus "github.com/tsarna/vinculum-bus"
	"github.com/tsarna/vinculum-rabbitmq/receiver"
	"github.com/tsarna/vinculum-rabbitmq/sender"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
)

// Client manages a single AMQP 0-9-1 connection shared by zero or more
// senders and zero or more receivers. Each sender and each receiver gets its
// own AMQP channel on Start.
//
// On connection loss, a background reconnect goroutine fires OnDisconnect,
// walks the brokers list with exponential backoff until a new connection is
// established, re-opens all sender + receiver channels, re-runs topology
// declares, re-registers consumers, and fires OnConnect. A separate
// per-channel watcher handles channel-level recovery — one channel dying
// without the connection dropping — by re-opening just that channel.
type Client struct {
	cfg Config

	// sockets maps each live *amqp.Connection to its *deadlineConn, so a close
	// can cap the socket's deadline.
	sockets sync.Map

	senders   []*sender.RMQSender
	receivers []*receiver.RMQReceiver

	mu       sync.Mutex
	started  bool
	stopping bool
	// drained says the client has been asked to stop consuming. It outlives
	// Drain because the reconnect and channel-recovery paths do not: they stay
	// live until Stop cancels the life context, and both of them end in
	// receiver.Start, which would register the consumer again. A shutdown would
	// then be consuming during the phase that waits for it to be finished.
	drained bool

	// connected tracks whether OnConnect has fired without a subsequent
	// OnDisconnect. Used to guarantee OnDisconnect fires exactly once per
	// connect/disconnect cycle (no double-fire when Stop runs after the
	// reconnect goroutine has already observed a drop, no missed fire when
	// Stop is the disconnect trigger).
	connected bool

	lifeCtx       context.Context
	cancelLife    context.CancelFunc
	reconnectDone chan struct{}
	// watchers tracks the per-channel watchers, sender and receiver, so Stop
	// can wait for them as it waits for reconnectDone. Only the reconnect
	// goroutine starts them, and Stop waits only after that goroutine has
	// exited, so no Go can race the Wait.
	//
	// A receiver watcher's recovery calls receiver.Stop, which waits for a
	// delivery in flight until it finishes or a drain gives up on it. So does
	// this Stop's own receiver.Stop, so joining the watchers adds no wait a
	// shutdown did not already have.
	watchers sync.WaitGroup

	conn        *amqp.Connection
	receiverChs []*amqp.Channel
	senderChs   []*amqp.Channel

	metrics *ClientMetrics
}

// NewClient returns an unstarted Client. Add senders and receivers via
// AddSender / AddReceiver, then call Start.
func NewClient(cfg Config) *Client {
	if cfg.Logger == nil {
		cfg.Logger = zap.NewNop()
	}
	if cfg.ReconnectBackoff == nil {
		cfg.ReconnectBackoff = DefaultReconnectBackoff
	}
	if cfg.CloseTimeout <= 0 {
		cfg.CloseTimeout = DefaultCloseTimeout
	}
	var meter metric.Meter
	if cfg.MeterProvider != nil {
		meter = cfg.MeterProvider.Meter("github.com/tsarna/vinculum-rabbitmq/client")
	}
	return &Client{
		cfg:     cfg,
		metrics: NewClientMetrics(cfg.ClientName, meter),
	}
}

// AddSender registers a sender with the client. Must be called before Start.
func (c *Client) AddSender(s *sender.RMQSender) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started {
		panic("rabbitmq client: AddSender after Start")
	}
	c.senders = append(c.senders, s)
}

// AddReceiver registers a receiver with the client. Must be called before Start.
func (c *Client) AddReceiver(r *receiver.RMQReceiver) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.started {
		panic("rabbitmq client: AddReceiver after Start")
	}
	c.receivers = append(c.receivers, r)
}

// IsConnected reports whether the client currently holds a live connection to a
// broker: OnConnect has fired without a subsequent OnDisconnect.
//
// It is a snapshot, not a guarantee — the connection may drop between this call
// and the next publish — which is what makes it useful for a health probe and
// useless as a precondition. A caller that wants to publish should publish and
// handle the error.
//
// False both before Start and after a drop the reconnect loop has not yet
// repaired, so a host reporting readiness from this correctly says "not ready"
// during a broker outage and recovers on its own.
func (c *Client) IsConnected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected
}

// Start launches the connection machinery and returns. It does not wait for a
// broker to answer.
//
// A background goroutine dials the brokers list with backoff until one accepts,
// opens one channel per sender and per receiver, declares receiver topology,
// registers consumers, fires OnConnect, and then watches for the connection to
// drop — at which point the same loop repairs it. The initial connection and a
// reconnection are therefore the same code path, and a broker that is not
// listening yet at process start is the same recoverable situation as one that
// goes away later.
//
// Start used to dial synchronously and return the failure, which meant the
// reconnect watcher was only ever spawned *after* a first success: a broker
// that was down at startup left the client dead for the life of the process,
// with the schedule its own Config described never running. It also made a
// host's boot wait on a third party — the caller could only find out by
// blocking.
//
// Errors returned here are configuration, not connectivity: no brokers, or a
// second Start. Use IsConnected to observe the connection, and OnConnect /
// OnDisconnect to react to it.
func (c *Client) Start(ctx context.Context) error {
	// Validated before any state is claimed, so a client that never launches
	// its goroutine also never leaves Stop waiting on one.
	if len(c.cfg.Brokers) == 0 {
		return errors.New("rabbitmq client: no brokers configured")
	}

	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return errors.New("rabbitmq client: already started")
	}
	c.started = true
	lifeCtx, cancel := context.WithCancel(ctx)
	c.lifeCtx = lifeCtx
	c.cancelLife = cancel
	// Created here rather than on a successful connect, so Stop can wait for
	// the goroutine to exit whether or not it ever reached a broker.
	c.reconnectDone = make(chan struct{})
	c.mu.Unlock()

	go c.connectAndWatch(lifeCtx)
	return nil
}

// connectAndWatch establishes the first connection and then keeps it, for the
// life of the client. It is the only goroutine that owns the connection.
func (c *Client) connectAndWatch(ctx context.Context) {
	defer func() {
		c.mu.Lock()
		done := c.reconnectDone
		c.mu.Unlock()
		if done != nil {
			close(done)
		}
	}()

	conn, ok := c.connect(ctx, true)
	if !ok {
		return // ctx cancelled before the first connection
	}
	c.watchConnAndReconnect(ctx, conn.NotifyClose(make(chan *amqp.Error, 1)))
}

// Stop tears down all consumers, channels, and the connection. Safe to call
// before Start or repeatedly. Cancels the reconnect goroutine and the channel
// watchers and waits for them to exit before returning.
//
// It waits for a delivery still being handled, however long that takes. The
// bounded shutdown is Drain(ctx) then Stop: once a drain's deadline has passed
// with a delivery still running, nothing waits on that delivery again.
func (c *Client) Stop() error {
	c.mu.Lock()
	// Set before the early return, not after it. Stopping is a stronger
	// statement than draining, so it should never leave a client answering
	// "not drained" — and one of the paths through that return is a Stop
	// racing a Start, where a connect already under way is exactly the thing
	// that would otherwise go on to register a consumer.
	c.drained = true
	if c.stopping || !c.started {
		c.stopping = true
		c.mu.Unlock()
		return nil
	}
	c.stopping = true
	cancel := c.cancelLife
	reconnectDone := c.reconnectDone
	c.mu.Unlock()

	// Cancel the life context first. The reconnect goroutine watches for
	// this and will exit promptly (even mid-backoff). The receivers'
	// delivery loops also observe this and exit.
	if cancel != nil {
		cancel()
	}
	if reconnectDone != nil {
		<-reconnectDone
	}

	// Stop receivers (resets their internal cancel/loopDone state so the
	// instances can be reused if necessary). A receiver that gave up on a
	// delivery during an earlier drain says so here rather than blocking on it,
	// and the answer travels back with whatever closing the connection reports.
	var stopErrs []error
	for _, r := range c.receivers {
		stopErrs = append(stopErrs, r.Stop())
	}

	// Fire OnDisconnect exactly once if the reconnect goroutine hadn't
	// already done it for the last connection drop.
	c.mu.Lock()
	wasConnected := c.connected
	c.connected = false
	c.mu.Unlock()
	if wasConnected {
		c.metrics.SetConnected(context.Background(), false)
		if c.cfg.OnDisconnect != nil {
			c.cfg.OnDisconnect(context.Background())
		}
	}

	// Disconnect senders so further OnEvent calls return "not connected".
	for _, s := range c.senders {
		s.SetChannel(nil)
	}

	c.mu.Lock()
	conn := c.conn
	c.conn = nil
	c.senderChs = nil
	c.receiverChs = nil
	c.mu.Unlock()

	// The channels are not closed one by one first. Each channel.close is a
	// round trip with no deadline, and the connection close takes every
	// channel with it, on the broker and in the library alike.
	if conn != nil {
		stopErrs = append(stopErrs, c.closeConn(conn))
	}

	// A watcher already inside a channel recovery when the context was
	// cancelled finishes that recovery before it notices, and logs as it goes.
	// Waited for after the connection is closed, not before, because closing
	// it is what ends a recovery's channel open, confirm.select or topology
	// declare against a broker that has stopped answering.
	c.watchers.Wait()
	return errors.Join(stopErrs...)
}

// Drain withdraws every receiver's consumer and waits for the deliveries the
// broker has already sent to be handled. It is the first phase of a graceful
// shutdown: afterwards the client takes on no new work, and everything else
// still works — the connection is up, the channels are open, and every delivery
// tag handed out is still good, so acknowledgements for work still in flight
// arrive normally. Stop is what ends that.
//
// Every receiver drains at once, under the one deadline. They are independent,
// and what is being waited for is delivery — one receiver's slow action is no
// reason to cut another's short.
//
// Safe to call on a client that was never started, or twice.
func (c *Client) Drain(ctx context.Context) error {
	c.mu.Lock()
	receivers := c.receivers
	c.drained = true
	c.mu.Unlock()

	var wg sync.WaitGroup
	errs := make([]error, len(receivers))
	for i, r := range receivers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = r.Drain(ctx)
		}()
	}
	wg.Wait()

	return errors.Join(errs...)
}

// errDrained reports a channel recovery declined because the client has stopped
// consuming. It is not a failure — there is nothing to recover to, and no
// reconnect will follow — so the caller says so in its own words rather than
// reporting a broken connection during an orderly shutdown.
var errDrained = errors.New("client drained; not recovering the receiver channel")

// isDrained reports whether the client has been asked to stop consuming, so the
// connect and recovery paths can skip the work of starting a receiver that
// would refuse anyway.
//
// It is an optimisation, not the guarantee. Reading it and then calling
// receiver.Start are two steps, and a drain can land between them; what makes
// that safe is the receiver refusing under its own lock. This only keeps a
// shutdown from opening channels and declaring topology it has no use for.
func (c *Client) isDrained() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.drained
}

// setupChannels opens one channel per sender and one per receiver on conn,
// declares each receiver's topology, and starts each receiver's delivery
// loop. On any failure, partial state is cleaned up and the error is
// returned.
func (c *Client) setupChannels(ctx context.Context, conn *amqp.Connection) error {
	senderChs := make([]*amqp.Channel, 0, len(c.senders))
	receiverChs := make([]*amqp.Channel, 0, len(c.receivers))
	senderCloses := make([]chan *amqp.Error, 0, len(c.senders))
	receiverCloses := make([]chan *amqp.Error, 0, len(c.receivers))

	cleanup := func() {
		for _, r := range c.receivers {
			// Discarded here and at every other recovery site: Stop reports a
			// delivery a drain gave up on, and no drain has run on these paths
			// — the channel died, which is a different story with its own log.
			_ = r.Stop()
		}
		for _, s := range c.senders {
			s.SetChannel(nil)
		}
		for _, ch := range receiverChs {
			_ = ch.Close()
		}
		for _, ch := range senderChs {
			_ = ch.Close()
		}
	}

	for i, s := range c.senders {
		ch, err := conn.Channel()
		if err != nil {
			cleanup()
			return fmt.Errorf("rabbitmq client %q: open channel for sender %d: %w", c.cfg.ClientName, i, err)
		}
		senderCloses = append(senderCloses, notifyClose(ch))
		s.SetChannel(ch)
		senderChs = append(senderChs, ch)
	}

	for _, r := range c.receivers {
		ch, err := conn.Channel()
		if err != nil {
			cleanup()
			return fmt.Errorf("rabbitmq client %q: open channel for receiver %q: %w", c.cfg.ClientName, r.Queue(), err)
		}
		closes := notifyClose(ch)
		if topoErr := r.DeclareTopology(ch); topoErr != nil {
			_ = ch.Close()
			cleanup()
			return fmt.Errorf("rabbitmq client %q: %w", c.cfg.ClientName, topoErr)
		}
		// Not started once the client has been drained. This runs on every
		// connect, including one that completes *during* a shutdown — a broker
		// that was down at boot and came back, or a reconnect that landed
		// between the drain and the stop. Registering the consumer again there
		// would put the process back to consuming during the phase that waits
		// for it to have finished.
		//
		// The receiver's own refusal answers the same way, because a drain can
		// land after the check and before Start registers the consumer. It is
		// the decision this check was making, arrived at a moment later, and
		// tearing down every channel over it would turn an orderly shutdown
		// into a reconnect.
		var startErr error
		if c.isDrained() {
			startErr = receiver.ErrDrained
		} else {
			startErr = r.Start(ctx, ch)
		}
		// A Stop on another goroutine — a channel recovery rolling back, or a
		// disconnect — is still finishing with the previous read cycle. It gives
		// the cycle up before it waits for the delivery loop, so that a stuck
		// delivery cannot keep a second Stop waiting, and a Start in that window
		// would install a second loop over a live one. The refusal is transient
		// and belongs to that other goroutine, so this one defers to it the way
		// the gate prescribes: Stop, then retry.
		//
		// "Defers to it" rather than "waits for it", because the Stop below is
		// not tied to the one this Start was refused by. If that one finishes
		// and a recovery starts the receiver again before this line runs, this
		// Stop takes and retires *that* cycle and the retry installs its own.
		// Which is the outcome wanted: this is the connect path of the live
		// connection, so the receiver is its to drive, and a recovery left
		// holding a channel for a connection that has been replaced rolls it
		// back when it finds c.conn changed.
		//
		// Once, not in a loop. A failure here costs a reconnect attempt, and a
		// client with max_reconnect_attempts set must not be able to spend them
		// losing this race.
		//
		// Not bounded, and no worse than before for it. The gate's Stop waits
		// out whichever Stop owns the cycle, and that one is bounded only by a
		// drain's deadline — of which there is none on a recovery rollback or a
		// disconnect, so a stuck delivery holds it for as long as it runs. That
		// is already what a reconnect does to itself: handleDisconnect stops
		// every receiver before it dials, with the same unbounded wait, which is
		// what TestAReconnectDoesNotStartASecondLoopBehindAStuckRecovery pins.
		// What bounds the whole thing is Client.Drain(ctx) ahead of the stop.
		//
		// Retried on the same channel, which is safe because the receiver asks
		// the gate before it registers anything: a refusal it saw coming left no
		// consumer behind, so the retry's basic.consume cannot collide with one.
		// The exception is a Stop that took the cycle after that question was
		// answered, where the refusal arrives with a consumer registered and the
		// receiver withdraws it. If that withdrawal is not confirmed the retry
		// draws a 406 on the tag, which closes the channel and spends the
		// attempt — the same outcome as not retrying at all, reported less
		// clearly.
		if errors.Is(startErr, bus.ErrStopping) {
			_ = r.Stop()
			startErr = r.Start(ctx, ch)
		}
		if errors.Is(startErr, receiver.ErrDrained) {
			c.cfg.Logger.Info("rabbitmq client: connected while draining; not consuming",
				zap.String("client", c.cfg.ClientName),
				zap.String("queue", r.Queue()))
		} else if startErr != nil {
			_ = ch.Close()
			cleanup()
			return fmt.Errorf("rabbitmq client %q: start receiver %q: %w", c.cfg.ClientName, r.Queue(), startErr)
		}
		receiverChs = append(receiverChs, ch)
		receiverCloses = append(receiverCloses, closes)
	}

	c.mu.Lock()
	c.senderChs = senderChs
	c.receiverChs = receiverChs
	c.mu.Unlock()

	// Spawn per-channel watchers. These detect channel-level errors (an
	// individual channel dying without taking the connection with it) and
	// re-open just the affected channel rather than waiting for the
	// connection-level reconnect loop to rebuild everything.
	for i, closes := range senderCloses {
		c.watchers.Go(func() { c.watchSenderChannel(ctx, i, closes) })
	}
	for i, closes := range receiverCloses {
		c.watchers.Go(func() { c.watchReceiverChannel(ctx, i, closes) })
	}
	return nil
}

// errSetupAbandoned reports a connection setup that Stop closed the connection
// under, because it had not finished within CloseTimeout.
var errSetupAbandoned = errors.New("setup did not finish within the close timeout after Stop; connection closed")

// setupWithinStop runs setupChannels, and closes conn under it if Stop
// cancels ctx and the setup has not finished CloseTimeout later.
//
// Stop waits for the connect goroutine before it closes the connection, and
// every step of a setup is a round trip with no deadline. Against a broker
// that has stopped answering, closing the connection is what ends them. A
// setup that is merely in progress is given the time to finish, so a Stop that
// lands during an ordinary connect still gets the orderly shutdown.
func (c *Client) setupWithinStop(ctx context.Context, conn *amqp.Connection) error {
	finished := make(chan struct{})
	exited := make(chan struct{})
	var abandoned bool
	go func() {
		defer close(exited)
		select {
		case <-finished:
			return
		case <-ctx.Done():
		}
		grace := time.NewTimer(c.cfg.CloseTimeout)
		defer grace.Stop()
		select {
		case <-finished:
			return
		case <-grace.C:
		}
		abandoned = true
		_ = c.closeConn(conn)
	}()

	err := c.setupChannels(ctx, conn)
	close(finished)
	<-exited
	if abandoned && err == nil {
		err = errSetupAbandoned
	}
	return err
}

// closeConn closes conn, waiting no longer than CloseTimeout for the broker to
// acknowledge it. Closing it ends every round trip still waiting on it.
func (c *Client) closeConn(conn *amqp.Connection) error {
	deadline := time.Now().Add(c.cfg.CloseTimeout)
	if sock, ok := c.sockets.Load(conn); ok {
		_ = sock.(*deadlineConn).capAt(deadline)
	}
	return conn.CloseDeadline(deadline)
}

// notifyClose arms ch's close notification for the channel's watcher.
//
// Armed as soon as the channel is open, not by the watcher once it runs. A
// channel that has already closed answers NotifyClose by closing the listener
// without an error, which a watcher reads as an orderly close and returns on —
// so a close landing before a late watcher armed its own listener went
// unrecovered and unlogged, and left the channel dead.
//
// Buffered, because the library delivers the close error with a blocking send.
func notifyClose(ch *amqp.Channel) chan *amqp.Error {
	return ch.NotifyClose(make(chan *amqp.Error, 1))
}

// watchConnAndReconnect blocks on the current connection's NotifyClose
// channel; on close, fires OnDisconnect, tears down stale per-channel state,
// reconnects with backoff, and arms the next NotifyClose. Exits when the
// life context is cancelled (Stop was called).
//
// Called only from connectAndWatch, which owns the goroutine and closes
// reconnectDone when this returns.
func (c *Client) watchConnAndReconnect(ctx context.Context, closeNotif chan *amqp.Error) {
	for {
		select {
		case <-ctx.Done():
			return
		case amqpErr, ok := <-closeNotif:
			// Drain race with Stop: prefer ctx.Done if both are ready.
			if ctx.Err() != nil {
				return
			}
			if !ok {
				// closeNotif was closed without an error (graceful close
				// initiated by the library, e.g. user-Closed connection).
				return
			}
			c.cfg.Logger.Warn("rabbitmq client: connection closed; reconnecting",
				zap.String("client", c.cfg.ClientName),
				zap.Error(amqpErr))
			c.handleDisconnect(ctx)

			newConn, ok := c.connect(ctx, false)
			if !ok {
				return // ctx cancelled, or the attempt limit was reached
			}
			closeNotif = newConn.NotifyClose(make(chan *amqp.Error, 1))
		}
	}
}

// handleDisconnect stops receivers, disconnects senders, and fires
// OnDisconnect (only if we were previously in the connected state).
func (c *Client) handleDisconnect(ctx context.Context) {
	c.mu.Lock()
	wasConnected := c.connected
	c.connected = false
	c.mu.Unlock()

	for _, r := range c.receivers {
		_ = r.Stop()
	}
	for _, s := range c.senders {
		s.SetChannel(nil)
	}

	if wasConnected {
		c.metrics.SetConnected(ctx, false)
		if c.cfg.OnDisconnect != nil {
			c.cfg.OnDisconnect(ctx)
		}
	}
}

// connect loops dialing brokers (walking the list in order each attempt) with
// backoff between attempts. On a successful dial + channel setup, fires
// OnConnect and returns the new connection. Returns false if ctx is cancelled
// before a connection is established, or if the attempt limit was reached.
//
// initial distinguishes the first connection from a repair of a lost one. They
// are the same work, and deliberately the same code — what differs is only how
// each is accounted for and how long it is allowed to go on:
//
//   - MaxReconnectAttempts bounds a repair, never the first connection. It is
//     documented as governing reconnection, and a broker that is not listening
//     yet at process start is an ordinary situation rather than one to give up
//     on — the host is reporting itself not-ready throughout, which is the
//     honest thing to do about it and costs nothing to keep doing.
//   - The reconnection counter is not incremented for a connection that was
//     never lost, or every process start would record one.
func (c *Client) connect(ctx context.Context, initial bool) (*amqp.Connection, bool) {
	backoff := c.cfg.ReconnectBackoff
	if backoff == nil {
		backoff = DefaultReconnectBackoff
	}

	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return nil, false
		}

		// Giving up is checked before the attempt rather than after the backoff
		// so that MaxReconnectAttempts counts attempts made, not waits endured:
		// a limit of 3 dials the broker list three times.
		if max := c.cfg.MaxReconnectAttempts; !initial && max > 0 && attempt >= max {
			c.cfg.Logger.Error("rabbitmq client: giving up reconnection attempts",
				zap.String("client", c.cfg.ClientName),
				zap.Int("attempts", attempt),
				zap.Int("max_reconnect_attempts", max))
			return nil, false
		}

		for _, url := range c.cfg.Brokers {
			if ctx.Err() != nil {
				return nil, false
			}
			conn, dialErr := c.dialOne(url)
			if dialErr != nil {
				c.cfg.Logger.Warn("rabbitmq client: dial failed",
					zap.String("client", c.cfg.ClientName),
					zap.String("broker", redactURL(url)),
					zap.Bool("initial", initial),
					zap.Error(dialErr))
				continue
			}

			// Got a connection. Setup channels — any failure here means we
			// have a connection we can't use; close it and keep trying.
			if setupErr := c.setupWithinStop(ctx, conn); setupErr != nil {
				c.cfg.Logger.Warn("rabbitmq client: setup channels failed",
					zap.String("client", c.cfg.ClientName),
					zap.Bool("initial", initial),
					zap.Error(setupErr))
				_ = c.closeConn(conn)
				continue
			}

			c.mu.Lock()
			c.conn = conn
			c.connected = true
			c.mu.Unlock()

			c.metrics.SetConnected(ctx, true)
			if !initial {
				c.metrics.IncrReconnections(ctx)
			}

			msg := "rabbitmq client: reconnected"
			if initial {
				msg = "rabbitmq client: connected"
			}
			c.cfg.Logger.Info(msg,
				zap.String("client", c.cfg.ClientName),
				zap.String("broker", redactURL(url)),
				zap.Int("attempt", attempt))

			if c.cfg.OnConnect != nil {
				c.cfg.OnConnect(ctx)
			}
			return conn, true
		}

		delay := backoff(attempt)
		c.cfg.Logger.Info("rabbitmq client: all brokers failed; backing off",
			zap.String("client", c.cfg.ClientName),
			zap.Int("attempt", attempt),
			zap.Duration("delay", delay))
		select {
		case <-ctx.Done():
			return nil, false
		case <-time.After(delay):
		}
	}
}

// dialOne dials a single broker URL with the configured AMQP options.
func (c *Client) dialOne(url string) (*amqp.Connection, error) {
	amqpCfg := amqp.Config{
		Heartbeat:       c.cfg.Heartbeat,
		TLSClientConfig: c.cfg.TLSClientConfig,
	}
	if c.cfg.Username != "" || c.cfg.Password != "" {
		amqpCfg.SASL = []amqp.Authentication{
			&amqp.PlainAuth{Username: c.cfg.Username, Password: c.cfg.Password},
		}
	}
	dial := amqp.DefaultDial(c.dialTimeout(url))
	var sock *deadlineConn
	amqpCfg.Dial = func(network, addr string) (net.Conn, error) {
		conn, err := dial(network, addr)
		if err != nil {
			return nil, err
		}
		sock = &deadlineConn{Conn: conn}
		return sock, nil
	}
	conn, err := amqp.DialConfig(url, amqpCfg)
	if err != nil {
		return nil, err
	}
	c.sockets.Store(conn, sock)
	go func() {
		<-conn.NotifyClose(make(chan *amqp.Error, 1))
		c.sockets.Delete(conn)
	}()
	return conn, nil
}

// dialTimeout is ConnectionTimeout, or else what amqp091-go would use for url
// itself: its connection_timeout parameter, or 30s.
func (c *Client) dialTimeout(url string) time.Duration {
	if c.cfg.ConnectionTimeout > 0 {
		return c.cfg.ConnectionTimeout
	}
	if uri, err := amqp.ParseURI(url); err == nil && uri.ConnectionTimeout > 0 {
		return time.Duration(uri.ConnectionTimeout) * time.Millisecond
	}
	return 30 * time.Second
}

// isConnectionLevel reports whether an AMQP error code on a channel's
// NotifyClose channel indicates that the underlying connection has died (so
// we should defer to the connection-level reconnect loop) rather than just
// the channel (so we can re-open the channel on the same connection).
//
// The library already classifies the code: for an error the broker sent, Recover
// is set only for AMQP 0-9-1's soft (channel-level) exceptions, 311–313 and
// 403–406. Every other code is a hard exception, and that includes some below
// 500 — 320 CONNECTION_FORCED, which is what a broker sends when an operator
// closes the connection or the broker shuts down, and 402 INVALID_PATH. A
// code-range test would send the watcher into a channel recovery on a
// connection that is already gone. The errors the library raises itself on a
// channel's NotifyClose — 501, 504 and 505, for a failed socket, a closed
// channel and an unexpected frame — are all hard codes too.
//
// The watchers never pass nil: a close without an error closes the
// notification channel instead, and they return on that before asking. Nil is
// still answered, as connection-level, because it has no code to recover on.
func isConnectionLevel(err *amqp.Error) bool {
	return err == nil || !err.Recover
}

// watchSenderChannel watches the close-notify for a sender's channel and
// recovers it (opens a new channel on the same connection and re-installs
// it) on channel-level errors. Connection-level errors cause the watcher to
// exit and let the connection-level reconnect loop re-establish everything.
//
// closeNotif is the channel's close notification, armed by whoever opened it.
func (c *Client) watchSenderChannel(ctx context.Context, idx int, closeNotif chan *amqp.Error) {
	for {
		select {
		case <-ctx.Done():
			return
		case amqpErr, ok := <-closeNotif:
			if ctx.Err() != nil {
				return
			}
			if !ok {
				return
			}
			if isConnectionLevel(amqpErr) {
				c.cfg.Logger.Warn("rabbitmq client: sender channel closed (connection-level); deferring to reconnect",
					zap.String("client", c.cfg.ClientName),
					zap.Int("sender_index", idx),
					zap.Any("amqp_error", amqpErr))
				return
			}

			c.cfg.Logger.Warn("rabbitmq client: sender channel closed; attempting recovery",
				zap.String("client", c.cfg.ClientName),
				zap.Int("sender_index", idx),
				zap.Int("code", amqpErr.Code),
				zap.String("reason", amqpErr.Reason))

			newCloses, err := c.recoverSenderChannel(ctx, idx)
			if err != nil && ctx.Err() != nil {
				// Stop is under way and closes the connection anyway: the
				// recovery was abandoned, not failed, and no reconnect follows.
				return
			}
			if err != nil {
				c.cfg.Logger.Warn("rabbitmq client: sender channel recovery failed; deferring to reconnect",
					zap.String("client", c.cfg.ClientName),
					zap.Int("sender_index", idx),
					zap.Error(err))
				return
			}
			c.metrics.IncrChannelReopens(ctx)
			c.cfg.Logger.Info("rabbitmq client: sender channel recovered",
				zap.String("client", c.cfg.ClientName),
				zap.Int("sender_index", idx))
			closeNotif = newCloses
		}
	}
}

// watchReceiverChannel mirrors watchSenderChannel for receivers. Recovery
// includes stopping the receiver (to reset its internal state), re-running
// DeclareTopology on the new channel, and Start'ing again.
func (c *Client) watchReceiverChannel(ctx context.Context, idx int, closeNotif chan *amqp.Error) {
	for {
		select {
		case <-ctx.Done():
			return
		case amqpErr, ok := <-closeNotif:
			if ctx.Err() != nil {
				return
			}
			if !ok {
				return
			}
			if isConnectionLevel(amqpErr) {
				c.cfg.Logger.Warn("rabbitmq client: receiver channel closed (connection-level); deferring to reconnect",
					zap.String("client", c.cfg.ClientName),
					zap.Int("receiver_index", idx),
					zap.Any("amqp_error", amqpErr))
				return
			}

			c.cfg.Logger.Warn("rabbitmq client: receiver channel closed; attempting recovery",
				zap.String("client", c.cfg.ClientName),
				zap.Int("receiver_index", idx),
				zap.Int("code", amqpErr.Code),
				zap.String("reason", amqpErr.Reason))

			newCloses, err := c.recoverReceiverChannel(ctx, idx)
			if err != nil && ctx.Err() != nil {
				// Stop is under way and closes the connection anyway, as for
				// a sender: abandoned, not failed.
				return
			}
			if errors.Is(err, errDrained) {
				// Declined, not failed, and there will be no reconnect either:
				// the process is shutting down and this receiver has stopped
				// consuming on purpose.
				c.cfg.Logger.Info("rabbitmq client: receiver channel closed after the drain; not recovering it",
					zap.String("client", c.cfg.ClientName),
					zap.Int("receiver_index", idx))
				return
			}
			if err != nil {
				c.cfg.Logger.Warn("rabbitmq client: receiver channel recovery failed; deferring to reconnect",
					zap.String("client", c.cfg.ClientName),
					zap.Int("receiver_index", idx),
					zap.Error(err))
				return
			}
			c.metrics.IncrChannelReopens(ctx)
			c.cfg.Logger.Info("rabbitmq client: receiver channel recovered",
				zap.String("client", c.cfg.ClientName),
				zap.Int("receiver_index", idx))
			closeNotif = newCloses
		}
	}
}

// recoverSenderChannel opens a new channel on the current connection and
// installs it via sender.SetChannel (which re-applies confirm-mode and
// re-arms the returns watcher), returning the new channel's close
// notification. Returns an error if the connection is no longer available, in
// which case the caller should defer to the connection-level reconnect loop.
//
// A cancelled ctx means Stop is under way, so the recovery gives up rather than
// open a channel the teardown would close straight away. It checks before the
// open and again after it, before the channel reaches the sender.
func (c *Client) recoverSenderChannel(ctx context.Context, idx int) (chan *amqp.Error, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	c.mu.Lock()
	conn := c.conn
	connected := c.connected
	c.mu.Unlock()

	if !connected || conn == nil {
		return nil, errors.New("connection is not currently established")
	}
	if idx < 0 || idx >= len(c.senders) {
		return nil, fmt.Errorf("sender index %d out of range", idx)
	}

	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("open new sender channel: %w", err)
	}
	closes := notifyClose(ch)
	if err := ctx.Err(); err != nil {
		_ = ch.Close()
		return nil, err
	}

	c.senders[idx].SetChannel(ch)

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != conn || !c.connected {
		// The connection was replaced while we were recovering. Roll back.
		c.senders[idx].SetChannel(nil)
		_ = ch.Close()
		return nil, errors.New("connection changed during recovery")
	}
	if idx < len(c.senderChs) {
		c.senderChs[idx] = ch
	}
	return closes, nil
}

// recoverReceiverChannel opens a new channel on the current connection,
// re-runs DeclareTopology, and re-starts the receiver, returning the new
// channel's close notification. r.Stop is called first to reset the receiver's
// internal cancel/done state — the delivery loop has already exited on its own
// when the underlying channel closed.
//
// A cancelled ctx means Stop is under way, and the recovery gives up, as a
// sender's does.
func (c *Client) recoverReceiverChannel(ctx context.Context, idx int) (chan *amqp.Error, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	c.mu.Lock()
	conn := c.conn
	connected := c.connected
	drained := c.drained
	c.mu.Unlock()

	if !connected || conn == nil {
		return nil, errors.New("connection is not currently established")
	}
	if idx < 0 || idx >= len(c.receivers) {
		return nil, fmt.Errorf("receiver index %d out of range", idx)
	}
	r := c.receivers[idx]

	// Before the round trips, not after them. Recovering a channel for a
	// receiver that is never going to consume again costs a channel open and a
	// topology declare, both against a broker the process is disconnecting
	// from — and the receiver's own refusal, arriving later, reads in the log
	// as a recovery that failed rather than one that was declined.
	//
	// Stopped on the way out even so, because that is what retires the delivery
	// tags this channel issued. Skipping it would leave them reading valid
	// until the client stops, so a settle in that window would reach a dead
	// channel and come back with a transport error instead of the reason that
	// says what became of the message.
	if drained {
		_ = r.Stop()
		return nil, errDrained
	}

	// Reset the receiver so r.Start does not error out as "already started".
	// The delivery loop has already exited (the deliveries channel was
	// closed when the underlying AMQP channel closed); r.Stop just clears
	// the bookkeeping.
	_ = r.Stop()

	// Asked again, because Stop waits for a delivery still in flight, and the
	// client may have been drained or stopped while it did. The round trips
	// below are what anything waiting on this recovery would wait for next,
	// against a broker the process is leaving — and one that has stopped
	// answering holds each of them until the heartbeat gives up.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.isDrained() {
		return nil, errDrained
	}

	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("open new receiver channel: %w", err)
	}
	closes := notifyClose(ch)
	if topoErr := r.DeclareTopology(ch); topoErr != nil {
		_ = ch.Close()
		return nil, fmt.Errorf("redeclare topology: %w", topoErr)
	}
	// Checked again, because the drain may have landed since. The receiver
	// refuses either way; this only avoids leaving a channel open for it.
	if c.isDrained() {
		_ = ch.Close()
		return nil, errDrained
	}
	if startErr := r.Start(ctx, ch); startErr != nil {
		_ = ch.Close()
		if errors.Is(startErr, receiver.ErrDrained) {
			return nil, errDrained
		}
		// Reported as itself rather than as a recovery that failed. This
		// recovery stopped the receiver above, so a Stop still holding the read
		// cycle is a third party's — the disconnect path's, after a second drop
		// — and that goroutine is about to reconnect and start the receiver
		// itself. Deferring to it is the right outcome, and not one to retry
		// here: the connection this recovery was working on is already going.
		//
		// Deliberately not folded into errDrained. The caller treats that as
		// "nothing will follow", which is the opposite of what is happening.
		if errors.Is(startErr, bus.ErrStopping) {
			return nil, fmt.Errorf("receiver is still stopping for the previous channel; deferring to the stop that owns it: %w", startErr)
		}
		return nil, fmt.Errorf("restart receiver: %w", startErr)
	}

	c.mu.Lock()
	replaced := c.conn != conn || !c.connected
	if !replaced && idx < len(c.receiverChs) {
		c.receiverChs[idx] = ch
	}
	c.mu.Unlock()
	if replaced {
		// Rolled back off the lock. The reconnect loop may already have taken
		// the loop this recovery started, so this Stop can wait on a delivery
		// in flight — and Drain needs c.mu to reach the receiver and give up on
		// it, as Stop does to tear the client down.
		_ = r.Stop()
		_ = ch.Close()
		return nil, errors.New("connection changed during recovery")
	}
	return closes, nil
}

// redactURL strips userinfo (username:password@) from a broker URL for log
// output. Falls back to the raw URL if parsing fails.
func redactURL(raw string) string {
	parsed, err := amqp.ParseURI(raw)
	if err != nil {
		return raw
	}
	scheme := parsed.Scheme
	host := parsed.Host
	vhost := parsed.Vhost
	if vhost == "/" || vhost == "" {
		return fmt.Sprintf("%s://%s:%d/", scheme, host, parsed.Port)
	}
	return fmt.Sprintf("%s://%s:%d/%s", scheme, host, parsed.Port, vhost)
}
