package receiver

import (
	"errors"
	"fmt"

	bus "github.com/tsarna/vinculum-bus"
	wire "github.com/tsarna/vinculum-wire"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

// ReceiverBuilder constructs an RMQReceiver with a fluent API.
type ReceiverBuilder struct {
	clientName     string
	queue          string
	subscriber     bus.Subscriber
	subscriptions  []Subscription
	defaultXform   DefaultRoutingKeyTransform
	prefetch       int
	exclusive      bool
	ackMode        AckMode
	wireFormat     wire.WireFormat
	onDecodeError  wire.DecodeErrorHook
	consumerTag    string
	declare        *Declare
	bindings       []Binding
	logger         *zap.Logger
	meterProvider  metric.MeterProvider
	tracerProvider trace.TracerProvider
}

// NewReceiver returns a ReceiverBuilder with default settings:
// default_routing_key_transform=dot_to_slash, prefetch=10,
// ack mode=AckAfterHandling.
func NewReceiver() *ReceiverBuilder {
	return &ReceiverBuilder{
		defaultXform: DefaultRKDotToSlash,
		prefetch:     10,
		logger:       zap.NewNop(),
	}
}

// WithClientName sets the vinculum client name used in metric attributes.
func (b *ReceiverBuilder) WithClientName(name string) *ReceiverBuilder {
	b.clientName = name
	return b
}

// WithQueue sets the AMQP queue to consume from (required).
func (b *ReceiverBuilder) WithQueue(queue string) *ReceiverBuilder {
	b.queue = queue
	return b
}

// WithSubscriber sets the vinculum bus.Subscriber that receives dispatched
// events (required).
func (b *ReceiverBuilder) WithSubscriber(s bus.Subscriber) *ReceiverBuilder {
	b.subscriber = s
	return b
}

// WithSubscription appends a routing-key subscription. Subscriptions are
// evaluated against each delivery's routing key in declaration order; first
// match wins.
func (b *ReceiverBuilder) WithSubscription(sub Subscription) *ReceiverBuilder {
	b.subscriptions = append(b.subscriptions, sub)
	return b
}

// WithDefaultTransform sets the fallback behaviour when no Subscription
// matches the delivery's routing key.
func (b *ReceiverBuilder) WithDefaultTransform(t DefaultRoutingKeyTransform) *ReceiverBuilder {
	b.defaultXform = t
	return b
}

// WithPrefetch sets the AMQP basic.qos prefetch count (default 10). 0 means
// unlimited: the broker will push the entire queue contents to the consumer
// in one burst, which can exhaust memory — avoid it outside small or
// short-lived queues.
func (b *ReceiverBuilder) WithPrefetch(n int) *ReceiverBuilder {
	b.prefetch = n
	return b
}

// WithExclusive sets the AMQP exclusive consumer flag. When true, only one
// consumer may be active on the queue at a time.
func (b *ReceiverBuilder) WithExclusive(v bool) *ReceiverBuilder {
	b.exclusive = v
	return b
}

// WithAckMode sets who settles a delivery with the broker, and when. Default:
// AckAfterHandling, which acknowledges once subscriber.OnEvent has returned
// without error.
func (b *ReceiverBuilder) WithAckMode(m AckMode) *ReceiverBuilder {
	b.ackMode = m
	return b
}

// WithWireFormat sets the wire format used to deserialize inbound payloads.
func (b *ReceiverBuilder) WithWireFormat(f wire.WireFormat) *ReceiverBuilder {
	b.wireFormat = f
	return b
}

// WithWireFormatName sets the wire format by name (e.g. "json", "auto").
func (b *ReceiverBuilder) WithWireFormatName(name string) *ReceiverBuilder {
	b.wireFormat = wire.ByName(name)
	return b
}

// WithDecodeErrorHook sets an observer invoked when an inbound body fails
// to deserialize. The hook cannot suppress the failure: the message is
// nacked either way. nil (the default) means no observer.
func (b *ReceiverBuilder) WithDecodeErrorHook(h wire.DecodeErrorHook) *ReceiverBuilder {
	b.onDecodeError = h
	return b
}

// WithConsumerTag sets the AMQP consumer tag.
//
// Empty (the default) means the receiver names itself
// `vinculum-<client>-<queue>`, which is what appears in `rabbitmqctl
// list_consumers`. It does not mean the consumer is nameless: passing an empty
// tag to Consume has the library generate one, but it is not returned to the
// caller — and a drain has to name the consumer to withdraw it.
//
// Either way the tag is truncated to fit an AMQP shortstr, since an over-length
// one is silently shortened on the wire and would then be unwithdrawable.
func (b *ReceiverBuilder) WithConsumerTag(tag string) *ReceiverBuilder {
	b.consumerTag = tag
	return b
}

// WithDeclare configures an active queue declaration. When set, DeclareTopology
// will create the queue (if it does not exist) with the given parameters on
// every connect / channel recovery. When unset (the default), DeclareTopology
// performs a passive declare that fails fast if the queue is missing.
func (b *ReceiverBuilder) WithDeclare(d Declare) *ReceiverBuilder {
	b.declare = &d
	return b
}

// WithBinding appends a queue→exchange binding to declare. DeclareTopology
// runs each binding on every connect / channel recovery. Bindings are
// idempotent at the broker.
func (b *ReceiverBuilder) WithBinding(binding Binding) *ReceiverBuilder {
	b.bindings = append(b.bindings, binding)
	return b
}

// WithLogger sets the logger.
func (b *ReceiverBuilder) WithLogger(l *zap.Logger) *ReceiverBuilder {
	if l != nil {
		b.logger = l
	}
	return b
}

// WithMeterProvider sets the OTel MeterProvider. nil disables metrics.
func (b *ReceiverBuilder) WithMeterProvider(p metric.MeterProvider) *ReceiverBuilder {
	b.meterProvider = p
	return b
}

// WithTracerProvider sets the OTel TracerProvider used to create process
// spans. nil means the global TracerProvider is used.
func (b *ReceiverBuilder) WithTracerProvider(tp trace.TracerProvider) *ReceiverBuilder {
	b.tracerProvider = tp
	return b
}

// Build validates configuration and returns an RMQReceiver.
func (b *ReceiverBuilder) Build() (*RMQReceiver, error) {
	if b.queue == "" {
		return nil, errors.New("rabbitmq receiver: queue is required")
	}
	if b.subscriber == nil {
		return nil, errors.New("rabbitmq receiver: subscriber is required")
	}
	for i, s := range b.subscriptions {
		if s.RoutingKeyPattern == "" {
			return nil, fmt.Errorf("rabbitmq receiver: subscription %d has empty RoutingKeyPattern", i)
		}
	}
	if b.wireFormat == nil {
		b.wireFormat = wire.Auto
	}
	if b.logger == nil {
		b.logger = zap.NewNop()
	}
	var meter metric.Meter
	if b.meterProvider != nil {
		meter = b.meterProvider.Meter("github.com/tsarna/vinculum-rabbitmq/receiver")
	}
	return &RMQReceiver{
		clientName:     b.clientName,
		queue:          b.queue,
		subscriber:     b.subscriber,
		subscriptions:  b.subscriptions,
		defaultXform:   b.defaultXform,
		prefetch:       b.prefetch,
		exclusive:      b.exclusive,
		ackMode:        b.ackMode,
		wireFormat:     b.wireFormat,
		onDecodeError:  b.onDecodeError,
		consumerTag:    b.consumerTag,
		declare:        b.declare,
		bindings:       b.bindings,
		logger:         b.logger,
		meterProvider:  b.meterProvider,
		tracerProvider: b.tracerProvider,
		// Named for the queue, because that is what identifies which of a
		// client's receivers an error came from — the client wraps its own name
		// around whatever this returns.
		gate:    bus.NewDrainGate(fmt.Sprintf("rabbitmq receiver %q", b.queue)),
		metrics: NewReceiverMetrics(b.clientName, meter),
	}, nil
}
