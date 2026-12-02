package receiver

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	bus "github.com/tsarna/vinculum-bus"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// drainFixture starts a receiver against a fake channel whose delivery channel
// is buffered, so a test can put messages on it before or after a drain and see
// which of them are handled.
func drainFixture(t *testing.T, mode AckMode, sub bus.Subscriber) (*RMQReceiver, *fakeChannel, *fakeAcknowledger) {
	t.Helper()

	r, err := NewReceiver().
		WithClientName("c").
		WithQueue("q").
		WithSubscriber(sub).
		WithAckMode(mode).
		Build()
	require.NoError(t, err)

	fc := &fakeChannel{deliveriesChan: make(chan amqp.Delivery, 16)}
	require.NoError(t, r.Start(context.Background(), fc))
	t.Cleanup(func() { _ = r.Stop() })

	return r, fc, &fakeAcknowledger{}
}

// drained drains with a bound, so a receiver that will not stop consuming
// fails the line that knows what went wrong instead of blocking until the
// package times out somewhere else.
func drained(t *testing.T, r *RMQReceiver) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return r.Drain(ctx)
}

// deliver puts one message on the fake channel, if it is still open.
func deliver(fc *fakeChannel, a amqp.Acknowledger, body string, tag uint64) bool {
	fc.mu.Lock()
	ch := fc.deliveriesChan
	fc.mu.Unlock()
	if ch == nil {
		return false
	}
	ch <- amqp.Delivery{Acknowledger: a, RoutingKey: "a.b", Body: []byte(body), DeliveryTag: tag}
	return true
}

func waitCalls(t *testing.T, sub *fakeSubscriber, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		sub.mu.Lock()
		defer sub.mu.Unlock()
		return sub.calls >= n
	}, 3*time.Second, 5*time.Millisecond, "the receiver never delivered %d messages", n)
}

func calls(sub *fakeSubscriber) int {
	sub.mu.Lock()
	defer sub.mu.Unlock()
	return sub.calls
}

// A receiver names its own consumer so that draining has something to withdraw.
// A broker-assigned tag is never handed back, so without this there would be no
// way to stop consuming short of giving up the channel — and giving up the
// channel is exactly what invalidates every outstanding delivery tag.
func TestStartRegistersANamedConsumer(t *testing.T) {
	_, fc, _ := drainFixture(t, AckAfterHandling, &fakeSubscriber{})

	fc.mu.Lock()
	defer fc.mu.Unlock()
	assert.Equal(t, "vinculum-c-q", fc.lastConsumeArgs.consumer,
		"a receiver with no configured tag should name itself")
}

func TestAConfiguredConsumerTagIsUsedAsGiven(t *testing.T) {
	r, err := NewReceiver().
		WithClientName("c").
		WithQueue("q").
		WithSubscriber(&fakeSubscriber{}).
		WithConsumerTag("chosen").
		Build()
	require.NoError(t, err)

	fc := &fakeChannel{deliveriesChan: make(chan amqp.Delivery, 4)}
	require.NoError(t, r.Start(context.Background(), fc))
	t.Cleanup(func() { _ = r.Stop() })

	fc.mu.Lock()
	defer fc.mu.Unlock()
	assert.Equal(t, "chosen", fc.lastConsumeArgs.consumer)
}

// The point of a drain: deliveries already sent are finished, and no more are
// taken on. Stopping does both at once, which is why a shutdown that only has
// Stop cannot stop consuming before it disconnects.
func TestDrainWithdrawsTheConsumer(t *testing.T) {
	sub := &fakeSubscriber{}
	r, fc, a := drainFixture(t, AckAfterHandling, sub)

	require.True(t, deliver(fc, a, "before", 1))
	waitCalls(t, sub, 1)

	require.NoError(t, drained(t, r))

	fc.mu.Lock()
	cancels, tag := fc.cancelCalls, fc.lastCancelled
	fc.mu.Unlock()
	assert.Equal(t, 1, cancels, "the drain did not withdraw the consumer")
	assert.Equal(t, "vinculum-c-q", tag)

	// The broker sends nothing after a cancel, which the fake models by closing
	// the delivery channel — so there is no way left to offer one.
	assert.False(t, deliver(fc, a, "after", 2), "the consumer was not withdrawn")
	assert.Equal(t, 1, calls(sub))
}

// Withdrawing the consumer rather than cancelling a context is what makes the
// prefetched backlog survive. The broker closes the delivery channel *behind*
// what it has already sent, so those messages are handled and acknowledged
// instead of being redelivered on the next boot — up to `prefetch` of them,
// ten by default.
func TestDrainHandlesWhatTheBrokerHadAlreadySent(t *testing.T) {
	b := newBlocker()
	r, fc, a := drainFixture(t, AckAfterHandling, b)

	for i := 1; i <= 5; i++ {
		require.True(t, deliver(fc, a, "m", uint64(i)))
	}
	// Held inside the first delivery, with the other four still queued. Without
	// this the loop simply consumes all five as they arrive and the drain has no
	// backlog to preserve, so the test passes whatever the drain does with one —
	// which is how it read before.
	<-b.entered

	result := make(chan error, 1)
	go func() { result <- drained(t, r) }()

	// The withdrawal has happened and the four are still queued behind the held
	// delivery. From here, a drain that ended the loop by cancelling instead
	// would abandon them.
	require.Eventually(t, func() bool { return cancels(fc) == 1 },
		2*time.Second, time.Millisecond, "the drain never withdrew the consumer")
	close(b.release)

	require.NoError(t, <-result)
	assert.Equal(t, int64(5), b.handled.Load(), "the drain abandoned the prefetched backlog")
	a.mu.Lock()
	defer a.mu.Unlock()
	assert.Equal(t, 5, a.acks, "the backlog was handled but not acknowledged")
}

// A drained receiver is still connected on the same channel, and the delivery
// tag it handed out before the drain still acknowledges. On AMQP this is the
// whole reason draining and stopping are separate: a tag means nothing except
// on the channel that issued it, so a receiver that closed its channel to stop
// consuming would invalidate every outstanding acknowledgement in the act of
// stopping.
func TestDrainLeavesAnOutstandingTagAbleToAcknowledge(t *testing.T) {
	sub := &capturingSubscriber{}
	r, fc, a := drainFixture(t, AckManual, sub)

	require.True(t, deliver(fc, a, "hi", 7))
	require.Eventually(t, func() bool { return sub.ctx.Load() != nil },
		3*time.Second, 5*time.Millisecond)

	require.NoError(t, drained(t, r))
	require.Equal(t, 1, r.Unsettled(), "nothing settled it yet")

	settler := bus.SettlerFromContext(*sub.ctx.Load())
	require.NotNil(t, settler)
	settled, err := settler.Ack(context.Background())
	require.NoError(t, err, "the tag went stale during the drain")
	assert.True(t, settled)

	a.mu.Lock()
	defer a.mu.Unlock()
	assert.Equal(t, 1, a.acks)
	assert.Equal(t, 0, r.Unsettled())
}

// And the same acknowledgement after Stop must fail, because there the channel
// really is going away. The epoch is what separates the two, and moving it in
// Drain would make draining indistinguishable from stopping.
func TestStopRetiresTheTagsThatDrainKept(t *testing.T) {
	sub := &capturingSubscriber{}
	r, fc, a := drainFixture(t, AckManual, sub)

	require.True(t, deliver(fc, a, "hi", 7))
	require.Eventually(t, func() bool { return sub.ctx.Load() != nil },
		3*time.Second, 5*time.Millisecond)

	require.NoError(t, drained(t, r))
	require.NoError(t, r.Stop())

	settler := bus.SettlerFromContext(*sub.ctx.Load())
	settled, err := settler.Ack(context.Background())
	assert.False(t, settled)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "channel reconnected")

	a.mu.Lock()
	defer a.mu.Unlock()
	assert.Zero(t, a.acks, "an acknowledgement went out on a channel that had gone")
}

// A channel too far gone to carry a basic.cancel must not leave the drain
// waiting on a loop nothing will end. Those deliveries are unacknowledged, so
// the broker redelivers them — the same outcome as the channel dying on its
// own, which is what has happened.
func TestDrainFallsBackWhenTheConsumerCannotBeWithdrawn(t *testing.T) {
	sub := &fakeSubscriber{}
	r, fc, _ := drainFixture(t, AckAfterHandling, sub)

	fc.mu.Lock()
	fc.cancelErr = errors.New("channel/connection is not open")
	fc.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, r.Drain(ctx), "the drain did not fall back to ending the loop")
}

// What the shutdown phase reads. Under manual settle nothing acknowledges the
// delivery until the configuration does, so the count is what says the process
// still owes the broker an answer.
func TestUnsettledCountsWhatIsStillOwed(t *testing.T) {
	sub := &capturingSubscriber{}
	r, fc, a := drainFixture(t, AckManual, sub)

	assert.Equal(t, 0, r.Unsettled())

	require.True(t, deliver(fc, a, "one", 1))
	// Waiting on the captured context rather than on the count: the count is
	// incremented where the settler is built, which is *before* the subscriber
	// runs, so a wait on it can win the race to read a context that is not
	// there yet.
	require.Eventually(t, func() bool { return sub.ctx.Load() != nil },
		3*time.Second, 5*time.Millisecond)
	require.Equal(t, 1, r.Unsettled())

	settler := bus.SettlerFromContext(*sub.ctx.Load())
	_, err := settler.Nack(context.Background(), "no")
	require.NoError(t, err)
	assert.Equal(t, 0, r.Unsettled(), "a nacked delivery is still on the books")

	require.NoError(t, drained(t, r))
}

// Under AckNone the broker considered the message delivered when it sent it.
// There is no settler and nothing to answer for, so nothing should be counted —
// a count that never comes down makes every later shutdown wait out its budget.
func TestAckNoneCountsNothing(t *testing.T) {
	sub := &fakeSubscriber{}
	r, fc, a := drainFixture(t, AckNone, sub)

	require.True(t, deliver(fc, a, "hi", 1))
	waitCalls(t, sub, 1)

	assert.Equal(t, 0, r.Unsettled())
	require.NoError(t, drained(t, r))
	assert.Equal(t, 0, r.Unsettled())
}

// capturingSubscriber keeps the delivery context so a test can settle through
// the settler riding on it, as a configuration does.
type capturingSubscriber struct {
	bus.BaseSubscriber
	ctx atomic.Pointer[context.Context]
}

func (s *capturingSubscriber) OnEvent(ctx context.Context, _ string, _ any, _ map[string]string) error {
	s.ctx.Store(&ctx)
	return nil
}

// watcher sees deliveries go past and settles none of them, which is a
// disposition of its own rather than a subscriber that forgot.
type watcher struct {
	bus.BaseSubscriber
	seen atomic.Int64
}

func (w *watcher) OnEvent(context.Context, string, any, map[string]string) error {
	w.seen.Add(1)
	return nil
}

func (w *watcher) DeliveryDisposition() bus.Disposition { return bus.Observed }

// The only path through a delivery that reaches no settler at all: every
// failure here nacks, and a nack releases. An observing subscriber makes the
// framework settle point return without acting, so nothing is ever going to
// settle the delivery.
func TestUnsettledDoesNotLeakOnAnObservingSubscriber(t *testing.T) {
	w := &watcher{}
	r, fc, a := drainFixture(t, AckAfterHandling, w)

	require.True(t, deliver(fc, a, "hi", 1))
	require.Eventually(t, func() bool { return w.seen.Load() == 1 },
		3*time.Second, 5*time.Millisecond)

	assert.Eventually(t, func() bool { return r.Unsettled() == 0 },
		2*time.Second, 10*time.Millisecond,
		"a delivery nothing will ever settle stayed on the books")
}

// blocker holds a delivery until it is released, so a test can be sure the
// receiver is mid-delivery when it drains, and records what the delivery's own
// context looked like on the far side of the wait.
type blocker struct {
	bus.BaseSubscriber
	entered chan struct{}
	release chan struct{}

	// ctx is the delivery's own context, captured on entry so a test can reach
	// the settler riding on it while the delivery is still held.
	ctx             atomic.Pointer[context.Context]
	errAfterRelease atomic.Pointer[error]

	// handled counts the deliveries that reached this subscriber, which is what
	// says whether a backlog was finished or abandoned.
	handled atomic.Int64
}

func newBlocker() *blocker {
	return &blocker{entered: make(chan struct{}, 1), release: make(chan struct{})}
}

// entered is signalled rather than closed, so a test that restarts a receiver
// past this subscriber does not panic on a second delivery.
func (b *blocker) OnEvent(ctx context.Context, _ string, _ any, _ map[string]string) error {
	b.ctx.Store(&ctx)
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-b.release
	err := ctx.Err()
	b.errAfterRelease.Store(&err)
	b.handled.Add(1)
	return nil
}

// A Stop that gives up on a delivery still retires every tag it handed out.
// That branch returns before the ordinary epoch bump, so it needs one of its
// own — and without it the abandoned delivery's settler reads valid past the
// channel's close, which on a channel that renumbers from 1 after a reconnect
// means acknowledging some other message.
func TestStopRetiresTagsEvenWhenItGivesUpOnADelivery(t *testing.T) {
	b := newBlocker()
	r, fc, a := drainFixture(t, AckManual, b)
	defer close(b.release)

	require.True(t, deliver(fc, a, "stuck", 1))
	<-b.entered

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	require.Error(t, r.Drain(ctx))
	require.Error(t, r.Stop(), "the stop should report the delivery it gave up on")

	// The stuck delivery's own tag, taken from the context it is still running
	// on. The channel is going with the connection, so this must be refused —
	// the give-up branch returns before the ordinary epoch bump and needs one
	// of its own.
	held := b.ctx.Load()
	require.NotNil(t, held)
	settled, err := bus.SettlerFromContext(*held).Ack(context.Background())
	assert.False(t, settled)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "channel reconnected")

	a.mu.Lock()
	defer a.mu.Unlock()
	assert.Zero(t, a.acks, "an acknowledgement went out on a channel that had gone")
}

// A consumer tag is a shortstr, and the wire encoder writes its length in one
// byte — so an over-length tag is silently truncated modulo 256 rather than
// rejected, and a tag that arrives shortened is one basic.cancel cannot name.
func TestTheDefaultConsumerTagStaysWithinAShortstr(t *testing.T) {
	long := capConsumerTag("vinculum-client-" + strings.Repeat("q", 500))
	assert.LessOrEqual(t, len(long), 255)
	assert.True(t, strings.HasPrefix(long, "vinculum-client-"),
		"the recognisable part is what should survive truncation")

	// Cut on a rune boundary: a shortstr is nominally UTF-8, and half a rune is
	// not a name.
	multibyte := capConsumerTag("vinculum-client-" + strings.Repeat("é", 300))
	assert.LessOrEqual(t, len(multibyte), 255)
	assert.True(t, utf8.ValidString(multibyte), "the tag was cut mid-rune")

	assert.Equal(t, "vinculum-c-q", capConsumerTag("vinculum-c-q"),
		"a short name should pass through untouched")

	assert.Equal(t, strings.Repeat("z", 255), capConsumerTag(strings.Repeat("z", 255)),
		"a tag that already fits must not be rewritten")
}

// A configured tag is capped on the way to the broker, not just by the helper.
// It can overrun a shortstr as easily as a generated one, and the failure is
// just as silent: the length goes out in one byte, so what arrives is a
// different tag from the one basic.cancel will name.
func TestAConfiguredTagIsCappedWhereItIsRegistered(t *testing.T) {
	r, err := NewReceiver().
		WithClientName("c").
		WithQueue("q").
		WithSubscriber(&fakeSubscriber{}).
		WithConsumerTag(strings.Repeat("z", 400)).
		Build()
	require.NoError(t, err)

	fc := &fakeChannel{deliveriesChan: make(chan amqp.Delivery, 4)}
	require.NoError(t, r.Start(context.Background(), fc))
	t.Cleanup(func() { _ = r.Stop() })

	fc.mu.Lock()
	defer fc.mu.Unlock()
	assert.LessOrEqual(t, len(fc.lastConsumeArgs.consumer), 255,
		"an over-length tag reached Consume and would arrive truncated")
}

// Withdrawing the consumer is a synchronous round trip with no deadline of its
// own: it unblocks when the heartbeat reader gives up — three missed intervals
// — and never at all when heartbeats are disabled. Running it inline would put
// the unbounded part *before* the bound, handing a broker that has stopped
// answering the power to keep the process from exiting.
func TestDrainIsBoundedEvenWhileWithdrawingTheConsumer(t *testing.T) {
	sub := &fakeSubscriber{}
	r, fc, _ := drainFixture(t, AckAfterHandling, sub)

	block := make(chan struct{})
	defer close(block)
	fc.mu.Lock()
	fc.cancelBlock = block
	fc.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	// Off the test's own goroutine, so a drain that blocks on the cancel fails
	// this line rather than hanging the package until some later timeout.
	result := make(chan error, 1)
	go func() { result <- r.Drain(ctx) }()

	select {
	case err := <-result:
		require.Error(t, err, "the drain waited for a cancel that never came back")
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(2 * time.Second):
		t.Fatal("the drain blocked on withdrawing the consumer, past its own deadline")
	}
}

// consumeHoldingChannel holds Consume until release is closed, so a test can
// land a Drain while Start is off its lock for the round trip.
type consumeHoldingChannel struct {
	*fakeChannel
	entered chan struct{}
	release chan struct{}
}

func (c *consumeHoldingChannel) Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (<-chan amqp.Delivery, error) {
	close(c.entered)
	<-c.release
	return c.fakeChannel.Consume(queue, consumer, autoAck, exclusive, noLocal, noWait, args)
}

// The same refusal again, for a drain that lands *during* Start — after its
// first check, while it is registering the consumer. That Drain finds no loop
// and reports a clean drain, so Start must not install one afterwards, and
// must not leave the consumer it registered on the channel either: the connect
// path keeps the channel of a receiver it did not start.
func TestStartRefusesADrainThatLandsDuringConsume(t *testing.T) {
	r, err := NewReceiver().
		WithClientName("c").
		WithQueue("q").
		WithSubscriber(&fakeSubscriber{}).
		Build()
	require.NoError(t, err)

	ch := &consumeHoldingChannel{
		fakeChannel: &fakeChannel{deliveriesChan: make(chan amqp.Delivery, 4)},
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	started := make(chan error, 1)
	go func() { started <- r.Start(context.Background(), ch) }()
	<-ch.entered

	require.NoError(t, drained(t, r), "nothing was consuming yet, so the drain is clean")
	close(ch.release)

	startErr := <-started
	require.ErrorIs(t, startErr, ErrDrained, "Start installed a loop after the drain had answered for it")

	// That no loop is running is the gate's, and structural: a refused Start
	// never installed a cycle, because the refusal and the installation are the
	// same critical section. What is this library's, and what is left to assert,
	// is the undo — the consumer Start had already registered on the broker is
	// withdrawn, by the name Consume was given.
	ch.mu.Lock()
	defer ch.mu.Unlock()
	assert.Equal(t, 1, ch.cancelCalls, "the consumer Start registered was left on the channel")
	assert.Equal(t, ch.lastConsumeArgs.consumer, ch.lastCancelled)
}

// Under AckNone the broker settled every delivery it sent the moment it sent
// it, so the ones a refused Start withdraws from cannot be redelivered. They
// are dropped, which no-ack consumption accepts at shutdown, and logged.
func TestStartRefusedUnderAckNoneLogsWhatItDiscarded(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	r, err := NewReceiver().
		WithClientName("c").
		WithQueue("q").
		WithSubscriber(&fakeSubscriber{}).
		WithAckMode(AckNone).
		WithLogger(zap.New(core)).
		Build()
	require.NoError(t, err)

	ch := &consumeHoldingChannel{
		fakeChannel: &fakeChannel{deliveriesChan: make(chan amqp.Delivery, 4)},
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
	started := make(chan error, 1)
	go func() { started <- r.Start(context.Background(), ch) }()
	<-ch.entered

	require.NoError(t, drained(t, r))
	require.True(t, deliver(ch.fakeChannel, nil, "one", 1))
	require.True(t, deliver(ch.fakeChannel, nil, "two", 2))
	close(ch.release)
	require.ErrorIs(t, <-started, ErrDrained)

	entries := logs.FilterMessageSnippet("discarded the no-ack deliveries").All()
	require.Len(t, entries, 1)
	assert.Equal(t, int64(2), entries[0].ContextMap()["discarded"])
}

// The consumer a refused Start withdraws is withdrawn under Start's context.
// The client's Stop cancels that context and then waits for Start before it
// closes the connection, and closing the connection is the only other thing
// that would end a cancel the broker never answers (#19). Under AckNone the
// count of what was discarded must not wait on that cancel either.
func TestARefusedStartDoesNotWaitOnAnUnansweredCancel(t *testing.T) {
	for name, mode := range map[string]AckMode{"after handling": AckAfterHandling, "none": AckNone} {
		t.Run(name, func(t *testing.T) {
			r, err := NewReceiver().
				WithClientName("c").
				WithQueue("q").
				WithSubscriber(&fakeSubscriber{}).
				WithAckMode(mode).
				Build()
			require.NoError(t, err)

			block := make(chan struct{})
			defer close(block)
			ch := &consumeHoldingChannel{
				fakeChannel: &fakeChannel{
					deliveriesChan: make(chan amqp.Delivery, 4),
					cancelBlock:    block,
				},
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			started := make(chan error, 1)
			go func() { started <- r.Start(ctx, ch) }()
			<-ch.entered

			require.NoError(t, drained(t, r))
			close(ch.release)

			select {
			case err := <-started:
				t.Fatalf("Start returned before the cancel was answered or ctx ended: %v", err)
			case <-time.After(50 * time.Millisecond):
			}
			cancel()

			select {
			case err := <-started:
				assert.ErrorIs(t, err, ErrDrained)
			case <-time.After(2 * time.Second):
				t.Fatal("Start waited on basic.cancel past its context")
			}
		})
	}
}

// stopResult is what one concurrent Stop saw: its error, and the epoch as it
// stood the instant that Stop returned. Read there rather than afterwards,
// because what is being tested is an ordering — a Stop must not return before
// the tags it was answering for have been retired — and reading the epoch after
// both have returned cannot tell the two orders apart.
type stopResult struct {
	err   error
	epoch uint64
}

// stopConcurrently calls Stop on n goroutines, the way the client's channel
// recovery, its reconnect and its shutdown each do, and returns their results.
// It does not return until every one of them has entered Stop, so that the
// delivery they are waiting on is still in flight when they get there and
// exactly one of them owns the cycle.
//
// The barrier is "entered Stop", not "took the cycle", which is the gate's own
// business and not observable from here. The remaining window is the few
// instructions between the two, and its failure mode is a test that proves less
// than it meant to rather than one that passes something broken.
func stopConcurrently(t *testing.T, r *RMQReceiver, n int) <-chan stopResult {
	t.Helper()
	var entered atomic.Int64
	results := make(chan stopResult, n)
	for i := 0; i < n; i++ {
		go func() {
			entered.Add(1)
			err := r.Stop()
			results <- stopResult{err: err, epoch: r.epoch.Load()}
		}()
	}
	require.Eventually(t, func() bool {
		return entered.Load() == int64(n)
	}, 2*time.Second, time.Millisecond, "only %d of %d Stops ever started", entered.Load(), n)
	return results
}

// No Stop returns before the cycle's tags have been retired. The caller of one
// may start the receiver again at once, and an epoch moved after that would
// retire the new cycle's tags instead of the old one's — so the Stop that does
// not own the cycle waits for the one that does, including its retire.
func TestNoStopReturnsBeforeTheEpochHasMoved(t *testing.T) {
	b := newBlocker()
	r, fc, a := drainFixture(t, AckAfterHandling, b)

	require.True(t, deliver(fc, a, "slow", 1))
	<-b.entered
	before := r.epoch.Load()

	stops := stopConcurrently(t, r, 2)
	// Released only once both are in Stop, so neither can have found the
	// delivery already finished and taken the empty path through.
	close(b.release)

	for i := 0; i < 2; i++ {
		got := <-stops
		require.NoError(t, got.err)
		assert.Equal(t, before+1, got.epoch,
			"a Stop returned before the tags of the cycle it answered for were retired")
	}
	assert.Equal(t, before+1, r.epoch.Load(), "the epoch moved more than once for one cycle")
}

// cancels reports how many consumers have been withdrawn on fc.
func cancels(fc *fakeChannel) int {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.cancelCalls
}

// consumes reports how many consumers have been registered on fc.
func consumes(fc *fakeChannel) int {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.consumeCalls
}

// holdingChannel is a fake channel that holds Consume until it is released.
func holdingChannel() *consumeHoldingChannel {
	return &consumeHoldingChannel{
		fakeChannel: &fakeChannel{deliveriesChan: make(chan amqp.Delivery, 4)},
		entered:     make(chan struct{}),
		release:     make(chan struct{}),
	}
}

type startResult struct {
	ch  *consumeHoldingChannel
	err error
}

// The consumer a drain withdraws belongs to the cycle that is actually reading.
//
// The channel-recovery and reconnect paths each open a channel and start the
// receiver on their own goroutine, so two Starts can be registering consumers at
// the same time on two different channels, and one of them is going to be
// refused. The refusal and the record of which channel the receiver is consuming
// on are therefore one decision: a receiver left holding the refused Start's
// channel would withdraw a consumer there, report that reading had stopped at
// the source — and so give the gate no reason to end the live loop the other way
// — and then spend the whole drain deadline waiting for a loop nothing had
// asked to stop.
//
// Both Starts are held inside Consume until both have arrived, so they reach
// that decision together on every run rather than when the scheduler happens to
// overlap them.
func TestADrainWithdrawsTheConsumerOfTheCycleThatIsReading(t *testing.T) {
	r, err := NewReceiver().
		WithClientName("c").
		WithQueue("q").
		WithSubscriber(&fakeSubscriber{}).
		Build()
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Stop() })

	first, second := holdingChannel(), holdingChannel()
	results := make(chan startResult, 2)
	for _, ch := range []*consumeHoldingChannel{first, second} {
		go func() { results <- startResult{ch: ch, err: r.Start(context.Background(), ch)} }()
	}
	<-first.entered
	<-second.entered
	close(first.release)
	close(second.release)

	var live, refused *consumeHoldingChannel
	for i := 0; i < 2; i++ {
		got := <-results
		if got.err == nil {
			live = got.ch
			continue
		}
		refused = got.ch
		assert.ErrorIs(t, got.err, bus.ErrAlreadyStarted,
			"the second Start was refused for some reason other than the first having installed a cycle")
	}
	require.NotNil(t, live, "neither Start installed a cycle")
	require.NotNil(t, refused, "both Starts installed a cycle")

	// The refused Start withdrew the consumer it had already registered; the
	// live one's is still registered, because nothing has drained yet.
	require.Equal(t, 1, cancels(refused.fakeChannel), "the refused Start left its consumer on the channel")
	require.Equal(t, 0, cancels(live.fakeChannel))

	require.NoError(t, drained(t, r))

	assert.Equal(t, 1, cancels(live.fakeChannel),
		"the drain did not withdraw the consumer the live loop was reading from")
	assert.Equal(t, 1, cancels(refused.fakeChannel),
		"the drain withdrew a consumer on the refused Start's channel")
}

// A Start refused while a Stop is still finishing with the previous cycle is
// refused transiently, and says so: the Stop gives the cycle up before it waits
// for the delivery loop, so that a stuck delivery cannot hold up a second Stop,
// and a Start in that window would install a second loop over a live one.
//
// Both halves matter to a caller, which cannot tell that refusal from a real
// failure except by its error. The client does not apply the remedy this test
// ends with — the Stop it would need is not tied to the cycle the Start was
// refused by, so it tears the connection down and lets the reconnect try again
// (see client.go's note and vinculum-rabbitmq#27). What the remedy needs from
// the receiver is pinned here regardless, because that is where it will be
// applied from once the gate can stop a named cycle.
func TestAStartRefusedWhileStoppingSucceedsAfterAStop(t *testing.T) {
	b := newBlocker()
	r, fc, a := drainFixture(t, AckAfterHandling, b)

	require.True(t, deliver(fc, a, "slow", 1))
	<-b.entered
	stops := stopConcurrently(t, r, 1)

	// Polled, because which refusal is owed changes as that Stop proceeds —
	// "already started" until it takes the cycle, "stopping" from then until it
	// has finished with it — and the moment it takes the cycle is the gate's own
	// business, with nothing outside to observe it by. Each attempt gets a
	// channel of its own, so a poll made of calls leaves nothing behind.
	var attempts []*fakeChannel
	var startErr error
	deadline := time.Now().Add(2 * time.Second)
	for {
		ch := &fakeChannel{deliveriesChan: make(chan amqp.Delivery, 1)}
		attempts = append(attempts, ch)
		startErr = r.Start(context.Background(), ch)
		if errors.Is(startErr, bus.ErrStopping) || time.Now().After(deadline) {
			break
		}
		require.ErrorIs(t, startErr, bus.ErrAlreadyStarted,
			"a Start that raced a Stop was refused for a third reason")
		time.Sleep(time.Millisecond)
	}
	require.ErrorIs(t, startErr, bus.ErrStopping,
		"a Start landing while a Stop held the cycle was not refused as transient")
	// Refused before the broker heard of it, which is what asking the gate
	// first buys. Registering a second consumer under a live one's name is a
	// channel-level error on AMQP, so a Start that only found out afterwards
	// would cost the caller the channel it was given — and then another round
	// trip to withdraw what it should never have registered.
	for i, ch := range attempts {
		assert.Equal(t, 0, consumes(ch), "refused Start %d registered a consumer anyway", i)
		assert.Equal(t, 0, cancels(ch), "refused Start %d had something to withdraw", i)
	}

	close(b.release)
	require.NoError(t, (<-stops).err)

	require.NoError(t, r.Stop(), "the remedy's Stop found something left to do")
	fresh := &fakeChannel{deliveriesChan: make(chan amqp.Delivery, 4)}
	assert.NoError(t, r.Start(context.Background(), fresh),
		"a Start after the Stop that owned the cycle was still refused")
}
