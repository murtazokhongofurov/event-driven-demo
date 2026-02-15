package kafka

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/even-driven-demo/notification_service/internal/pkg/events"
	kafkago "github.com/segmentio/kafka-go"
)

// DLQMessage represents an event that has been sent to the Dead Letter Queue.
type DLQMessage struct {
	OriginalEvent *events.Event `json:"original_event"`
	FailedAt      time.Time     `json:"failed_at"`
	Reason        string        `json:"reason"`
	Consumer      string        `json:"consumer"`
	Retries       int           `json:"retries"`
}

// DLQProducer writes failed events to the DLQ topic.
type DLQProducer struct {
	writer *kafkago.Writer
}

// NewDLQProducer creates a DLQ producer for the given topic.
func NewDLQProducer(brokers []string, dlqTopic string) *DLQProducer {
	w := &kafkago.Writer{
		Addr:         kafkago.TCP(brokers...),
		Topic:        dlqTopic,
		Balancer:     &kafkago.LeastBytes{},
		RequiredAcks: kafkago.RequireAll,
	}
	return &DLQProducer{writer: w}
}

// Publish sends a failed event to the DLQ topic.
func (d *DLQProducer) Publish(ctx context.Context, event *events.Event, consumer string, retries int, reason string) error {
	dlqMsg := DLQMessage{
		OriginalEvent: event,
		FailedAt:      time.Now().UTC(),
		Reason:        reason,
		Consumer:      consumer,
		Retries:       retries,
	}

	data, err := json.Marshal(dlqMsg)
	if err != nil {
		return err
	}

	msg := kafkago.Message{
		Key:   []byte(event.Key),
		Value: data,
	}

	if err := d.writer.WriteMessages(ctx, msg); err != nil {
		log.Printf("[DLQ] failed to publish to DLQ: %v", err)
		return err
	}

	log.Printf("[DLQ] event_id=%s moved to DLQ after %d retries, reason: %s", event.EventID, retries, reason)
	return nil
}

// Close closes the DLQ writer.
func (d *DLQProducer) Close() error {
	return d.writer.Close()
}
