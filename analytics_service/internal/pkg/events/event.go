package events

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Event types
const (
	OrderCreated       = "OrderCreated"
	OrderStatusUpdated = "OrderStatusUpdated"
)

// Event is the common envelope for all events.
type Event struct {
	EventID       string          `json:"event_id"`
	EventType     string          `json:"event_type"`
	OccurredAt    time.Time       `json:"occurred_at"`
	SchemaVersion int             `json:"schema_version"`
	Key           string          `json:"key"`
	Payload       json.RawMessage `json:"payload"`
}

// OrderCreatedPayload represents the payload for an OrderCreated event.
type OrderCreatedPayload struct {
	OrderID     int64  `json:"order_id"`
	UserID      int64  `json:"user_id"`
	TotalAmount int64  `json:"total_amount"`
	Currency    string `json:"currency"`
}

// OrderStatusUpdatedPayload represents the payload for an OrderStatusUpdated event.
type OrderStatusUpdatedPayload struct {
	OrderID   int64  `json:"order_id"`
	OldStatus string `json:"old_status"`
	NewStatus string `json:"new_status"`
	Version   int    `json:"version"`
}

// NewEvent creates a new Event with a generated UUID and current timestamp.
func NewEvent(eventType string, key string, payload interface{}) (*Event, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return &Event{
		EventID:       uuid.New().String(),
		EventType:     eventType,
		OccurredAt:    time.Now().UTC(),
		SchemaVersion: 1,
		Key:           key,
		Payload:       data,
	}, nil
}

// Marshal serialises the event to JSON bytes.
func (e *Event) Marshal() ([]byte, error) {
	return json.Marshal(e)
}

// Unmarshal deserialises JSON bytes into an Event.
func Unmarshal(data []byte) (*Event, error) {
	var e Event
	if err := json.Unmarshal(data, &e); err != nil {
		return nil, err
	}
	return &e, nil
}
