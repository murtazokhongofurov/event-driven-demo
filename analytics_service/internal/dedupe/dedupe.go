package dedupe

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const ttl = 24 * time.Hour

// Deduplicator uses Redis to track processed event IDs.
type Deduplicator struct {
	client *redis.Client
}

// NewDeduplicator creates a new Redis-based deduplicator.
func NewDeduplicator(addr string) *Deduplicator {
	rdb := redis.NewClient(&redis.Options{
		Addr: addr,
	})
	return &Deduplicator{client: rdb}
}

func key(consumer, eventID string) string {
	return fmt.Sprintf("processed:%s:%s", consumer, eventID)
}

// IsProcessed checks if an event has already been processed by this consumer.
func (d *Deduplicator) IsProcessed(ctx context.Context, consumer, eventID string) (bool, error) {
	val, err := d.client.Exists(ctx, key(consumer, eventID)).Result()
	if err != nil {
		return false, err
	}
	return val > 0, nil
}

// MarkProcessed marks an event as processed with a TTL.
func (d *Deduplicator) MarkProcessed(ctx context.Context, consumer, eventID string) error {
	return d.client.Set(ctx, key(consumer, eventID), "1", ttl).Err()
}

// Close closes the Redis client.
func (d *Deduplicator) Close() error {
	return d.client.Close()
}
