package kafka

import (
	"context"
	"log"

	"github.com/even-driven-demo/order_service/internal/pkg/events"
	kafkago "github.com/segmentio/kafka-go"
)

// Producer wraps a kafka-go Writer.
type Producer struct {
	writer *kafkago.Writer
}

// NewProducer creates a new Kafka producer that writes to the given topic.
func NewProducer(brokers []string, topic string) *Producer {
	w := &kafkago.Writer{
		Addr:         kafkago.TCP(brokers...),
		Topic:        topic,
		Balancer:     &kafkago.LeastBytes{},
		RequiredAcks: kafkago.RequireAll,
	}
	return &Producer{writer: w}
}

// Publish serialises an event and writes it to Kafka.
func (p *Producer) Publish(ctx context.Context, event *events.Event) error {
	data, err := event.Marshal()
	if err != nil {
		return err
	}

	msg := kafkago.Message{
		Key:   []byte(event.Key),
		Value: data,
	}

	if err := p.writer.WriteMessages(ctx, msg); err != nil {
		log.Printf("[PRODUCER] failed to publish event %s: %v", event.EventID, err)
		return err
	}

	log.Printf("[PRODUCER] published event_id=%s type=%s key=%s", event.EventID, event.EventType, event.Key)
	return nil
}

// Close closes the underlying Kafka writer.
func (p *Producer) Close() error {
	return p.writer.Close()
}
