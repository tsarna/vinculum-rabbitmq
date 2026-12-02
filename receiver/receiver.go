package receiver

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	amqp "github.com/rabbitmq/amqp091-go"
	bus "github.com/tsarna/vinculum-bus"
	"github.com/tsarna/vinculum-rabbitmq/carrier"
	wire "github.com/tsarna/vinculum-wire"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

// channel is the subset of *amqp.Channel that RMQReceiver depends on. It
// exists so tests can substitute a fake channel without standing up a real
// broker. *amqp.Channel satisfies this interface implicitly — every method
// signature matches.
type channel interface {
	Qos(prefetchCount, prefetchSize int, global bool) error
	Consume(queue, consumer string, autoAck, exclusive, noLocal, noWait bool, args amqp.Table) (<-chan amqp.Delivery, error)
	// Cancel withdraws the consumer, which is how a receiver stops being sent
	// deliveries without giving up the channel it settles over. See Drain.
	Cancel(consumer string, noWait bool) error
	QueueDeclare(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error)
	QueueDeclarePassive(name string, durable, autoDelete, exclusive, noWait bool, args amqp.Table) (amqp.Queue, error)
	QueueBind(name, key, exchange string, noWait bool, args amqp.Table) error
}

// Declare describes optional active queue declaration. nil means passive
// (verify-only) declare.
type Declare struct {
	Durable    bool
	AutoDelete bool
}

// Binding describes a queue→exchange binding to declare on each connect or
// channel recovery. RoutingKey is the AMQP routing-key pattern.
type Binding struct {
	RoutingKey string
	Exchange   string
}

// RMQReceiver consumes AMQP deliveries from a single queue and dispatches
// them as vinculum events via a configured bus.Subscriber. Create via
// NewReceiver().Build().
//
// The receiver is a source (not a sink) — it does NOT implement bus.Subscriber.
// client.Client is responsible for: calling DeclareTopology on the channel,
// invoking Start with the live channel, and invoking Stop on shutdown or
// channel-level recovery.
type RMQReceiver struct {
	clientName    string
	queue         string
	subscriber    bus.Subscriber
	subscriptions []Subscription
	defaultXform  DefaultRoutingKeyTransform
	prefetch      int
	exclusive     bool
	ackMode       AckMode
	wireFormat    wire.WireFormat
	onDecodeError wire.DecodeErrorHook
	consumerTag   string
	declare       *Declare
	bindings      []Binding

	logger         *zap.Logger
	meterProvider  metric.MeterProvider
	tracerProvider trace.TracerProvider
	metrics        *ReceiverMetrics

	// gate carries the drain lifecycle this receiver shares with every other:
	// the two contexts, the bookkeeping a bounded drain needs, and the count of
	// what is still owed. The one thing the protocols genuinely differ about is
	// how reading stops, and for AMQP that is stopConsuming.
	gate *bus.DrainGate

	// ch is the channel deliveries are arriving on, and activeTag the consumer
	// tag this cycle registered under — the pair stopConsuming withdraws.
	// Withdrawing the consumer is the one way to stop being sent deliveries
	// while keeping the channel their acknowledgements travel over. activeTag
	// differs from consumerTag when nothing configured one. Nothing else here
	// touches ch; the client owns opening and closing it.
	//
	// Installed with the gate's read cycle rather than beside it: Start holds mu
	// across gate.Start, and only Stop's retire clears the pair. A pair
	// installed under a critical section of its own would be a second one, and
	// the channel-recovery and reconnect paths each start receivers on their own
	// goroutine — so the loser of that race could clear the winner's pair, or
	// leave the winner's loop reading one channel while a drain withdrew a
	// consumer on another, reported success, and left the gate no reason to end
	// the loop the other way.
	mu        sync.Mutex
	ch        channel
	activeTag string

	// epoch identifies the channel deliveries are currently arriving on. A
	// delivery tag only means anything on the channel that issued it, so a
	// settler stamps the epoch it was built under and refuses once it has
	// moved. retire is the only place it changes, because a receiver's channel
	// is only ever replaced across a Stop — and Drain is deliberately not such
	// a place, which is the whole of what draining adds here.
	epoch atomic.Uint64
}

// Unsettled reports how many deliveries this receiver has handed out that
// nothing has settled yet. See bus.DrainGate.Unsettled: it is not the number of
// unacknowledged deliveries the broker is holding, but the narrower thing a
// shutdown can usefully wait for — settles that are still coming.
func (r *RMQReceiver) Unsettled() int { return r.gate.Unsettled() }

// Queue returns the AMQP queue this receiver consumes from.
func (r *RMQReceiver) Queue() string { return r.queue }

// Subscriptions returns the configured routing-key subscriptions.
// client.Client uses this when declaring bindings on connect/reconnect.
func (r *RMQReceiver) Subscriptions() []Subscription { return r.subscriptions }

// DeclareTopology runs the optional active queue declare (or a passive-only
// verify, when WithDeclare was not called) and all WithBinding declarations
// on ch. client.Client calls this on every connect and on every channel
// recovery before invoking Start.
func (r *RMQReceiver) DeclareTopology(ch channel) error {
	if r.declare != nil {
		_, err := ch.QueueDeclare(r.queue, r.declare.Durable, r.declare.AutoDelete, false, false, nil)
		if err != nil {
			return fmt.Errorf("rabbitmq receiver: declare queue %q: %w", r.queue, err)
		}
	} else {
		_, err := ch.QueueDeclarePassive(r.queue, true, false, false, false, nil)
		if err != nil {
			return fmt.Errorf("rabbitmq receiver: passive declare queue %q: %w", r.queue, err)
		}
	}
	for _, b := range r.bindings {
		if err := ch.QueueBind(r.queue, b.RoutingKey, b.Exchange, false, nil); err != nil {
			return fmt.Errorf("rabbitmq receiver: bind queue %q to exchange %q key %q: %w", r.queue, b.Exchange, b.RoutingKey, err)
		}
	}
	return nil
}

// Start applies QoS, registers the consumer on ch, and spawns the delivery
// loop goroutine. It is called by client.Client after the connection is
// established and topology has been declared on ch.
//
// A second call to Start without an intervening Stop is an error.
func (r *RMQReceiver) Start(ctx context.Context, ch channel) error {
	// Asked before registering anything, because registering is a round trip and
	// undoing it is another — and because a second consumer under the same name
	// as a live one is not merely wasted traffic on AMQP but a channel-level
	// error, so a refusal that costs nothing here would cost the caller its
	// channel. The answer is the gate's own, so the two checks cannot disagree,
	// and it keeps the distinction the client depends on: ErrStopping is
	// transient, ErrAlreadyStarted is not.
	//
	// Advisory all the same. A drain can land immediately after it, which is why
	// the gate is asked again below, under the lock that installs the cycle —
	// that answer is the guarantee and this one is the saving.
	if err := r.gate.StartRefusal(); err != nil {
		return err
	}

	if r.prefetch > 0 {
		if err := ch.Qos(r.prefetch, 0, false); err != nil {
			return fmt.Errorf("rabbitmq receiver: qos prefetch=%d: %w", r.prefetch, err)
		}
	}

	// A consumer tag this receiver chose. Passing an empty one does not leave
	// the consumer nameless — amqp091-go generates `ctag-<program>-<n>` — but it
	// does leave *us* without the name: Consume does not return it, and the
	// only other place it appears is on a delivery, which is no use before the
	// first one arrives. Draining withdraws the consumer by name, so without
	// this there is no way to stop consuming short of giving up the channel,
	// and giving up the channel is what invalidates every outstanding
	// acknowledgement. It doubles as the identity `rabbitmqctl list_consumers`
	// shows, which is an improvement on the generated string.
	//
	// Unique by construction: the client opens one channel per receiver, and a
	// tag only has to be unique on its own channel.
	tag := r.consumerTag
	if tag == "" {
		tag = "vinculum-" + r.clientName + "-" + r.queue
	}
	// Capped whichever it came from. A configured tag is no less able to
	// overrun a shortstr than a generated one, and the failure is silent.
	tag = capConsumerTag(tag)

	deliveries, err := ch.Consume(r.queue, tag, r.ackMode == AckNone, r.exclusive, false, false, nil)
	if err != nil {
		return fmt.Errorf("rabbitmq receiver: consume %q: %w", r.queue, err)
	}

	// The consumer this receiver is now registered as, installed under the lock
	// the gate's refusal is taken behind, so that the cycle and the pair that
	// stops it go in together or neither does. Holding mu across gate.Start is
	// safe because the gate runs both of its hooks — stopConsuming and retire —
	// with its own lock released, so mu is only ever taken before the gate's and
	// never after it.
	//
	// prev is restored rather than cleared on a refusal: the refusal may be
	// ErrAlreadyStarted, where the pair that is installed belongs to a live
	// cycle and clearing it would leave that cycle's drain with no consumer to
	// withdraw.
	r.mu.Lock()
	prevCh, prevTag := r.ch, r.activeTag
	r.ch, r.activeTag = ch, tag
	// A Drain can have landed since the check above: the registration is a round
	// trip, made off the lock, and the gate is what refuses afterwards. A Drain
	// that ran in that window found no cycle and reported a clean drain, so
	// installing one now would put a receiver it has already answered for back
	// to consuming.
	err = r.gate.Start(ctx, 1, func(readCtx, workCtx context.Context) {
		r.runLoop(readCtx, workCtx, deliveries)
	})
	if err != nil {
		r.ch, r.activeTag = prevCh, prevTag
	}
	r.mu.Unlock()

	if err != nil {
		// Withdrawn by name rather than left for the caller's channel close:
		// the connect path keeps the channel of a receiver it did not start,
		// and a consumer left on it would hold its prefetch unacknowledged
		// until the connection closes. A cancel that fails leaves the same
		// thing, and they are redelivered then.
		//
		// Bounded by ctx for the reason the drain's withdrawal is: the client's
		// Stop waits for this Start before it closes the connection, and closing
		// it is what would end a cancel the broker never answers. ctx is the
		// life context that Stop cancels first. A cancel that timed out is not
		// confirmed, the same as one that failed.
		//
		// Off the lock, which is also why it is not deferred inside the critical
		// section above: it is a broker round trip, and mu is what Start, a
		// drain's withdrawal and a stop's retire all take.
		timedOut, cancelErr := cancelConsumer(ctx, ch, tag)
		if r.ackMode == AckNone {
			r.reportDiscarded(deliveries, cancelErr == nil && !timedOut)
		}
		return err
	}
	return nil
}

// cancelConsumer withdraws the consumer tag from ch, giving up when ctx ends
// first. basic.cancel waits for basic.cancel-ok with no deadline of its own, so
// against a broker that has stopped answering it returns only when the
// heartbeat reader gives up, or never with heartbeats disabled. timedOut reports
// that ctx ended first; the cancel may still land afterwards.
func cancelConsumer(ctx context.Context, ch channel, tag string) (timedOut bool, err error) {
	sent := make(chan error, 1) // buffered: the goroutine outlives a timeout
	go func() { sent <- ch.Cancel(tag, false) }()
	select {
	case err = <-sent:
		return false, err
	case <-ctx.Done():
		return true, nil
	}
}

// ErrDrained is wrapped by the error Start returns for a receiver that has been
// drained. It marks a refusal rather than a failure: the receiver stopped
// consuming on purpose, and the caller has nothing to retry.
//
// The gate's own sentinel, so that errors.Is answers the same whether the
// refusal came from this receiver's advisory check or from the gate.
var ErrDrained = bus.ErrDrained

// reportDiscarded counts the deliveries a refused Start received between
// registering its consumer and withdrawing it, and logs them. Under AckNone the
// broker settled each one when it sent it, so nothing redelivers them: they are
// lost, which no-ack consumption accepts at shutdown, and this makes the loss
// visible.
//
// After a cancel that succeeded, the library closes deliveries behind what it
// had buffered, so the whole backlog is counted. After one that failed there is
// no such promise, and only what is already waiting is.
func (r *RMQReceiver) reportDiscarded(deliveries <-chan amqp.Delivery, cancelled bool) {
	n := 0
	if cancelled {
		for range deliveries {
			n++
		}
	} else {
	buffered:
		for {
			select {
			case _, ok := <-deliveries:
				if !ok {
					break buffered
				}
				n++
			default:
				break buffered
			}
		}
	}
	if n > 0 {
		r.logger.Warn("rabbitmq receiver: drained while starting; discarded the no-ack deliveries the broker had already sent",
			zap.String("queue", r.queue),
			zap.Int("discarded", n))
	}
}

// capConsumerTag truncates a consumer tag to fit an AMQP shortstr.
//
// The cap is not advisory: the wire encoder writes the length as a single byte,
// so an over-length tag goes out silently truncated modulo 256 — and a tag that
// arrives shortened is one basic.cancel cannot name, which would leave a drain
// unable to withdraw the consumer it registered. The prefix is what makes a tag
// recognisable, so the tail is what gives way, on a rune boundary rather than
// mid-sequence.
func capConsumerTag(tag string) string {
	// The library's own limit, and the only one there is: a shortstr's length
	// is one byte. Capping shorter would silently rewrite a configured tag that
	// would have worked.
	const maxTag = 255
	if len(tag) <= maxTag {
		return tag
	}
	cut := maxTag
	for cut > 0 && !utf8.RuneStart(tag[cut]) {
		cut--
	}
	return tag[:cut]
}

// Drain withdraws the consumer and waits for the loop to finish what the
// broker had already sent. It leaves everything else alone: the channel stays
// open, the epoch does not move, and every delivery tag handed out stays good —
// so a message still travelling through a queue downstream acknowledges
// normally when the work lands.
//
// That last part is what separates this from Stop, and on AMQP it is the whole
// point: a delivery tag means nothing except on the channel that issued it, so
// a receiver that closed its channel to stop consuming would invalidate every
// outstanding acknowledgement in the act of stopping.
//
// basic.cancel rather than a cancelled context, because the broker then stops
// sending and closes the delivery channel *after* what it has already sent, so
// the prefetched backlog is handled rather than abandoned. With the default
// prefetch of ten that is up to ten messages that would otherwise be redelivered
// on the next boot. When the cancel cannot be sent — a channel already dying —
// the loop is ended the other way rather than waited on forever.
//
// Bounded by ctx, which the caller sizes: delivery runs user-supplied work.
// Terminal, and safe before Start, after Stop, or twice — see
// bus.DrainGate.Drain, which owns all of that. Terminality matters here in
// particular because the client's reconnect and channel-recovery paths both end
// in Start, so anything short of a permanent refusal would leave a window in
// which one of them put the receiver back to consuming.
func (r *RMQReceiver) Drain(ctx context.Context) error {
	return r.gate.Drain(ctx, r.stopConsuming)
}

// stopConsuming withdraws the consumer, and is the whole of what this receiver
// does differently from every other one: it is the gate's bus.StopReader. It
// reports whether reading was stopped at the source, which is what lets the
// loop finish the backlog rather than abandon it; false leaves the gate to end
// the loop by cancelling the read context instead.
//
// Withdrawing the consumer is a synchronous AMQP round trip, so the pair it
// needs is snapshotted and the lock released before it: basic.cancel waits for
// basic.cancel-ok with no deadline of its own, so against a connection that has
// stopped answering it unblocks only when the heartbeat reader gives up — three
// missed intervals, past a ten-second budget at the ten-second default, and
// never at all when heartbeats are disabled. Holding mu across that would put
// Start and a stop's retire behind a dead broker; the gate bounds it with the
// drain's own deadline, and a Stop that overtakes the drain cancels it.
func (r *RMQReceiver) stopConsuming(ctx context.Context) bool {
	r.mu.Lock()
	ch, tag := r.ch, r.activeTag
	r.mu.Unlock()

	if ch == nil {
		// Unreachable: the pair is installed under the lock the gate's own
		// refusal is taken behind, so a cycle the gate handed to this hook has
		// one. Answered rather than asserted, because false is the safe answer
		// — the gate ends the loop by cancelling, and the backlog is
		// redelivered rather than lost.
		return false
	}

	timedOut, err := cancelConsumer(ctx, ch, tag)
	if err != nil {
		// Reported only when the broker actually refused. A cancel that merely
		// outlived the budget may yet land, and may yet close the delivery
		// stream behind the backlog exactly as intended, so claiming a
		// redelivery here would be asserting an outcome that has not happened —
		// the drain reports its timeout, which is what did happen.
		r.logger.Warn("rabbitmq receiver: could not withdraw the consumer; "+
			"the deliveries the broker has already sent will be redelivered",
			zap.String("queue", r.queue),
			zap.String("consumer_tag", tag),
			zap.Error(err))
		return false
	}

	// A cancel that ran out of time is reported to nobody, deliberately. It may
	// yet land, and may yet close the delivery stream behind the backlog exactly
	// as intended, so there is no outcome to announce — and the two things that
	// cut it short both say something already. A drain whose own deadline passed
	// returns that deadline to its caller; a Stop that overtook the drain
	// cancelled this round trip because it is about to take the channel the
	// backlog would have been acknowledged over, which is a redelivery that stop
	// chose.
	return !timedOut
}

// Stop signals the delivery loop to exit and waits for it, then retires every
// delivery tag it handed out. It does not close the channel — that is the
// client's responsibility, so that channel-level recovery (Stop + Start with a
// fresh channel) is cheap.
//
// It waits for the loop, so a delivery still running finishes and settles
// normally — except after a Drain that timed out, which has already given that
// delivery a bounded chance it did not take. See bus.DrainGate.Stop, which owns
// that rule and the waiting; a plain Stop with no Drain before it waits for the
// delivery in flight however long it runs, so the bounded shutdown is Drain(ctx)
// and then Stop.
//
// Safe to call before Start (no-op) or repeatedly; repeated calls repeat the
// answer, as Drain's do.
func (r *RMQReceiver) Stop() error {
	return r.gate.Stop(r.retire)
}

// retire is this receiver's last act on a read cycle: it gives up the consumer
// the cycle registered and moves the epoch, which is what retires every delivery
// tag that cycle handed out.
//
// The gate runs it on the goroutine that owned the cycle, after the loop has
// finished or been given up on, and before any second Stop is released — which
// is what stops it landing after a caller has started the receiver again. A tag
// that outlived its channel acknowledges nothing, or, on a reconnected channel,
// acknowledges something else.
//
// After the loop, not before: a delivery still being handled synchronously when
// Stop was called acknowledges normally, which is what makes an ordinary
// shutdown not redeliver its last message. Only a settle arriving after handling
// has finished — one held by an async queue, or by a configuration settling on
// its own schedule — sees the new epoch, and for that one the tag really is
// gone. Draining first is what makes that set small: by the time a graceful
// shutdown reaches here the pipeline has emptied and those settles have been
// made.
//
// abandoned is not consulted. The channel is going either way, so the tags are
// dead either way, and a delivery the drain gave up on is exactly the one whose
// settle must be told the tag has gone rather than left to fail against a closed
// channel.
func (r *RMQReceiver) retire(abandoned bool) {
	r.mu.Lock()
	r.ch, r.activeTag = nil, ""
	r.mu.Unlock()
	r.epoch.Add(1)
}

// runLoop reads deliveries until the read context is cancelled or the
// deliveries channel is closed (the broker cancelled us, we withdrew the
// consumer, the channel closed, or the connection dropped). Each delivery is
// dispatched via handleDelivery.
//
// The two contexts are the same lifetime until a drain separates them. readCtx
// is the fallback way out of this loop; workCtx is what every delivery and
// every settle runs on, and outlives readCtx by the length of the shutdown.
// Passing readCtx to a delivery would mean the fallback cancelled the work it
// was ending, and cancelled the acknowledgement that work was about to produce.
//
// A drain does not use readCtx at all in the ordinary case: withdrawing the
// consumer closes the deliveries channel behind whatever the broker had already
// sent, so the loop finishes that backlog and leaves through the `!ok` branch.
//
// Returning is how this loop reports itself finished — the gate counts it out
// and closes the cycle. It must not stop its own receiver: a loop that called
// Stop or Drain would wait for itself. See bus.DrainGate.
func (r *RMQReceiver) runLoop(readCtx, workCtx context.Context, deliveries <-chan amqp.Delivery) {
	for {
		select {
		case <-readCtx.Done():
			return
		case d, ok := <-deliveries:
			if !ok {
				// Broker stopped sending us deliveries (consumer cancelled,
				// channel closed, or connection dropped). The client owns
				// recovery; we just exit.
				return
			}
			r.handleDelivery(workCtx, d)
		}
	}
}

// handleDelivery dispatches a single AMQP delivery. It is exposed for unit
// tests; production callers should use the goroutine started by Start.
func (r *RMQReceiver) handleDelivery(ctx context.Context, d amqp.Delivery) {
	// Extract inbound trace context + baggage from the AMQP headers onto the
	// live context. Done before headersToFields, which strips the W3C trace
	// keys from the business fields map. Extracting onto ctx (rather than a
	// fresh Background) keeps the producer's baggage available to
	// subscriber.OnEvent and the action expressions, while WithNewRoot below
	// still makes the consumer span an independent trace root.
	ctx = otel.GetTextMapPropagator().Extract(ctx, carrier.New(d.Headers))
	remoteSpanCtx := trace.SpanContextFromContext(ctx)

	// One settler per delivery, built before anything can fail, so that every
	// path out of here settles through the same object. Automatic
	// acknowledgement is then one policy over one mechanism rather than a
	// second route to the broker, and a configuration that settled the message
	// itself is not settled over the top of.
	settler, abandon := r.newSettler(d)

	vinculumTopic, fields, sub, fallbackAction, err := r.resolveTopicPart1(d.RoutingKey)
	if err != nil {
		r.logger.Error("rabbitmq receiver: routing", zap.String("routing_key", d.RoutingKey), zap.Error(err))
		r.metrics.RecordReceived(ctx, r.queue, "routing")
		r.nack(ctx, settler)
		return
	}
	switch fallbackAction {
	case fallbackIgnore:
		r.metrics.RecordReceived(ctx, r.queue, "") // pulled, intentionally dropped
		r.ack(ctx, settler)
		return
	case fallbackError:
		r.logger.Error("rabbitmq receiver: no subscription matched and default_routing_key_transform is error",
			zap.String("routing_key", d.RoutingKey))
		r.metrics.RecordReceived(ctx, r.queue, "no_subscription")
		r.nack(ctx, settler)
		return
	}

	// Headers → fields (filtering W3C trace context) merged with extracted captures.
	mergedFields := headersToFields(d.Headers)
	for k, v := range fields {
		if mergedFields == nil {
			mergedFields = make(map[string]string)
		}
		mergedFields[k] = v
	}

	// Deserialize body. A decode failure is fatal to the message: the
	// configured wire format is a contract, so a body that doesn't satisfy
	// it is nacked rather than delivered as raw bytes. Use wire format
	// "auto" for best-effort decoding.
	var msg any
	if d.Body != nil {
		var deserErr error
		msg, deserErr = r.wireFormat.Deserialize(d.Body)
		if deserErr != nil {
			r.logger.Error("rabbitmq receiver: deserialize failed",
				zap.String("routing_key", d.RoutingKey),
				zap.String("wire_format", r.wireFormat.Name()),
				zap.Error(deserErr))
			r.metrics.RecordReceived(ctx, r.queue, "deserialize")
			if r.onDecodeError != nil {
				r.onDecodeError(ctx, wire.DecodeError{
					Raw:    d.Body,
					Err:    deserErr,
					Format: r.wireFormat.Name(),
					// vinculumTopic here is the pre-VinculumTopicFunc
					// value; the func needs msg, which we don't have.
					Topic:  vinculumTopic,
					Fields: mergedFields,
					Attrs: map[string]string{
						"routing_key": d.RoutingKey,
						"exchange":    d.Exchange,
						"queue":       r.queue,
					},
				})
			}
			r.nack(ctx, settler)
			return
		}
	}

	// If a subscription matched, run its VinculumTopicFunc (now that msg is
	// known). nil func → dot_to_slash on routing key.
	if sub != nil {
		if sub.VinculumTopicFunc != nil {
			t, terr := sub.VinculumTopicFunc(d.RoutingKey, d.Exchange, mergedFields, msg)
			if terr != nil {
				r.logger.Error("rabbitmq receiver: vinculum_topic eval",
					zap.String("routing_key", d.RoutingKey),
					zap.Error(terr))
				r.metrics.RecordReceived(ctx, r.queue, "vinculum_topic")
				r.nack(ctx, settler)
				return
			}
			if t != "" {
				vinculumTopic = t
			} else {
				vinculumTopic = dotToSlash(d.RoutingKey)
			}
		} else {
			vinculumTopic = dotToSlash(d.RoutingKey)
		}
	}

	// Start a consumer span as a new trace root linked to the producer span
	// (the OTel async-messaging convention: the consumer trace is independent
	// but linked, not a child). The span covers subscriber.OnEvent.
	tp := r.tracerProvider
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	spanOpts := []trace.SpanStartOption{
		trace.WithNewRoot(),
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			semconv.MessagingSystemKey.String("rabbitmq"),
			semconv.MessagingDestinationNameKey.String(r.queue),
			semconv.MessagingRabbitmqDestinationRoutingKey(d.RoutingKey),
			semconv.MessagingOperationTypeDeliver, // value is "process" in semconv v1.26
			semconv.MessagingOperationNameKey.String("process"),
			attribute.String("vinculum.client.name", r.clientName),
		),
	}
	if remoteSpanCtx.IsValid() {
		spanOpts = append(spanOpts, trace.WithLinks(trace.Link{SpanContext: remoteSpanCtx}))
	}
	ctx, span := tp.Tracer("vinculum-rabbitmq/receiver").Start(ctx, "process "+vinculumTopic, spanOpts...)
	defer span.End()

	// Acknowledgement is a property of this delivery, and `fields` cannot carry
	// it — the bus rewrites those per subscription with that subscription's own
	// topic captures. The context can, and its values survive the async queue's
	// goroutine hop, so putting the settler here is what lets a subscription
	// several bus hops downstream acknowledge the message it handled.
	if settler != nil {
		ctx = bus.WithSettler(ctx, settler)
	}

	start := time.Now()
	err = r.subscriber.OnEvent(ctx, vinculumTopic, msg, mergedFields)
	elapsed := time.Since(start)

	// The settle point. Under AckAfterHandling this acknowledges a subscriber
	// that handled the delivery and leaves one that only queued it to settle at
	// its own completion; a failure nacks in every mode, because an unsettled
	// delivery is bounded by a settle deadline whose expiry nacks anyway — so
	// the choice is between dead-lettering a known failure now and holding a
	// prefetch slot until the deadline says the same thing later.
	//
	// It runs through the same settler a subscriber would have used, so a
	// configuration that settled the message itself does not have it settled
	// twice.
	bus.SettleOnReturn(ctx, r.subscriber, err)

	// An observing subscriber settles nothing and defers to nobody — it saw the
	// delivery go past. SettleOnReturn returns without acting, so no settle is
	// coming from anywhere and this delivery has to be released by hand or the
	// count never comes back down. It is the only path through here that
	// reaches no settler at all: every failure above nacks, and a nack releases.
	if abandon != nil && bus.DispositionOf(r.subscriber) == bus.Observed {
		abandon()
	}

	if err != nil {
		r.logger.Error("rabbitmq receiver: subscriber.OnEvent",
			zap.String("routing_key", d.RoutingKey),
			zap.String("vinculum_topic", vinculumTopic),
			zap.Error(err))
		span.SetAttributes(attribute.String("error.type", "subscriber"))
		span.RecordError(err)
		span.SetStatus(codes.Error, "subscriber")
		r.metrics.RecordProcessDuration(ctx, r.queue, elapsed, "subscriber")
		r.metrics.RecordReceived(ctx, r.queue, "subscriber")
		return
	}
	r.metrics.RecordProcessDuration(ctx, r.queue, elapsed, "")
	r.metrics.RecordReceived(ctx, r.queue, "")
}

// fallbackAction encodes what to do when no Subscription matched. It is set
// alongside vinculumTopic so the caller knows whether to deserialize/dispatch
// or take a shortcut.
type fallbackAction int

const (
	fallbackNone   fallbackAction = iota // a subscription matched OR a non-error/ignore default applies
	fallbackIgnore                       // ack and drop
	fallbackError                        // log + nack
)

// resolveTopicPart1 picks the matching Subscription (if any) and computes the
// fallback vinculum topic from the routing key + default transform. The
// VinculumTopicFunc (which needs the deserialized msg) is called by the
// caller after deserialization.
func (r *RMQReceiver) resolveTopicPart1(routingKey string) (vinculumTopic string, extracted map[string]string, sub *Subscription, fa fallbackAction, err error) {
	for i := range r.subscriptions {
		if f, ok := match(r.subscriptions[i].RoutingKeyPattern, routingKey); ok {
			return "", f, &r.subscriptions[i], fallbackNone, nil
		}
	}
	switch r.defaultXform {
	case DefaultRKDotToSlash:
		return dotToSlash(routingKey), nil, nil, fallbackNone, nil
	case DefaultRKVerbatim:
		return routingKey, nil, nil, fallbackNone, nil
	case DefaultRKError:
		return "", nil, nil, fallbackError, nil
	case DefaultRKIgnore:
		return "", nil, nil, fallbackIgnore, nil
	}
	return dotToSlash(routingKey), nil, nil, fallbackNone, nil
}

func dotToSlash(routingKey string) string {
	return strings.ReplaceAll(routingKey, ".", "/")
}

// traceHeaders is the set of W3C trace context keys injected by OTel
// propagators. These are filtered from the fields map so business metadata
// stays clean — the propagator has already extracted them into the context.
var traceHeaders = map[string]struct{}{
	"traceparent": {},
	"tracestate":  {},
	"baggage":     {},
}

// headersToFields converts an AMQP headers table to a string-keyed string
// map, filtering W3C trace context keys. Non-string values are formatted via
// fmt.Sprintf("%v", v). Returns nil for an empty input or when all entries
// are trace headers.
func headersToFields(h amqp.Table) map[string]string {
	if len(h) == 0 {
		return nil
	}
	m := make(map[string]string, len(h))
	for k, v := range h {
		if _, isTrace := traceHeaders[k]; isTrace {
			continue
		}
		switch val := v.(type) {
		case string:
			m[k] = val
		case []byte:
			m[k] = string(val)
		default:
			m[k] = fmt.Sprintf("%v", v)
		}
	}
	if len(m) == 0 {
		return nil
	}
	return m
}
