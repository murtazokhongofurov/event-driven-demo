package kafka

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/even-driven-demo/internal/dedupe"
	"github.com/even-driven-demo/internal/events"
	"github.com/even-driven-demo/internal/metrics"
	kafkago "github.com/segmentio/kafka-go"
)

// PermanentError indicates an error that should not be retried.
type PermanentError struct {
	Err error
}

func (e *PermanentError) Error() string { return e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

// NewPermanentError wraps an error as permanent (will not be retried).
func NewPermanentError(err error) *PermanentError {
	return &PermanentError{Err: err}
}

// HandlerFunc is the function signature for event handlers.
type HandlerFunc func(ctx context.Context, event *events.Event) error

// Consumer wraps a kafka-go Reader with retry logic and DLQ support.
type Consumer struct {
	reader       *kafkago.Reader
	dlq          *DLQProducer
	dedup        *dedupe.Deduplicator
	metrics      *metrics.Metrics
	consumerName string
	maxRetries   int
}

// NewConsumer creates a new Kafka consumer.
func NewConsumer(brokers []string, topic, groupID, consumerName string, dedup *dedupe.Deduplicator, dlq *DLQProducer, m *metrics.Metrics) *Consumer {
	r := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        groupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
		StartOffset:    kafkago.FirstOffset,
	})

	return &Consumer{
		reader:       r,
		dlq:          dlq,
		dedup:        dedup,
		metrics:      m,
		consumerName: consumerName,
		maxRetries:   5,
	}
}

// backoff returns the duration to wait for the given retry attempt (exponential backoff).
func backoff(attempt int) time.Duration {
	// 1s, 2s, 4s, 8s, 16s
	d := time.Second * time.Duration(1<<uint(attempt))
	return d
}

// Start begins consuming messages and processing them with the handler.
func (c *Consumer) Start(ctx context.Context, handler HandlerFunc) {
	log.Printf("[CONSUMER:%s] starting consumer on topic", c.consumerName)

	for {
		select {
		case <-ctx.Done():
			log.Printf("[CONSUMER:%s] shutting down", c.consumerName)
			return
		default:
		}

		msg, err := c.reader.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			log.Printf("[CONSUMER:%s] read error: %v", c.consumerName, err)
			continue
		}

		c.processMessage(ctx, msg, handler)
	}
}

func (c *Consumer) processMessage(ctx context.Context, msg kafkago.Message, handler HandlerFunc) {
	start := time.Now()

	event, err := events.Unmarshal(msg.Value)
	if err != nil {
		log.Printf("[CONSUMER:%s] failed to unmarshal message: %v", c.consumerName, err)
		return
	}

	// Deduplication check
	if c.dedup != nil {
		processed, err := c.dedup.IsProcessed(ctx, c.consumerName, event.EventID)
		if err != nil {
			log.Printf("[CONSUMER:%s] dedup check error: %v", c.consumerName, err)
		}
		if processed {
			log.Printf("[CONSUMER:%s] event_id=%s already processed, skipping (duplicate)", c.consumerName, event.EventID)
			return
		}
	}

	// Retry loop
	var lastErr error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if attempt > 0 {
			wait := backoff(attempt - 1)
			log.Printf("[CONSUMER:%s] event_id=%s retry %d/%d, backoff %v", c.consumerName, event.EventID, attempt, c.maxRetries, wait)
			c.metrics.IncrRetry()
			time.Sleep(wait)
		}

		if err := handler(ctx, event); err != nil {
			var permErr *PermanentError
			if errors.As(err, &permErr) {
				log.Printf("[CONSUMER:%s] event_id=%s permanent error: %v", c.consumerName, event.EventID, err)
				lastErr = err
				break
			}
			log.Printf("[CONSUMER:%s] event_id=%s attempt %d error: %v", c.consumerName, event.EventID, attempt, err)
			lastErr = err
			continue
		}

		// Success
		if c.dedup != nil {
			if err := c.dedup.MarkProcessed(ctx, c.consumerName, event.EventID); err != nil {
				log.Printf("[CONSUMER:%s] failed to mark processed: %v", c.consumerName, err)
			}
		}

		c.metrics.IncrProcessed()
		c.metrics.RecordLatency(time.Since(start))
		log.Printf("[CONSUMER:%s] event_id=%s type=%s processed successfully", c.consumerName, event.EventID, event.EventType)
		return
	}

	// All retries exhausted – send to DLQ
	log.Printf("[CONSUMER:%s] event_id=%s exhausted retries, sending to DLQ", c.consumerName, event.EventID)
	c.metrics.IncrDLQ()
	if c.dlq != nil {
		reason := "unknown"
		if lastErr != nil {
			reason = lastErr.Error()
		}
		if err := c.dlq.Publish(ctx, event, c.consumerName, c.maxRetries, reason); err != nil {
			log.Printf("[CONSUMER:%s] failed to publish to DLQ: %v", c.consumerName, err)
		}
	}
}

// Close closes the underlying reader.
func (c *Consumer) Close() error {
	return c.reader.Close()
}
