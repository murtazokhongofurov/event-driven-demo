package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/even-driven-demo/analytics_service/internal/db"
	"github.com/even-driven-demo/analytics_service/internal/pkg/events"
)

// Handler processes events for the analytics service.
type Handler struct {
	db *db.ClickHouseDB
}

// NewHandler creates a new analytics handler.
func NewHandler(database *db.ClickHouseDB) *Handler {
	return &Handler{db: database}
}

// HandleEvent processes a single event.
func (h *Handler) HandleEvent(ctx context.Context, event *events.Event) error {
	switch event.EventType {
	case events.OrderCreated:
		return h.handleOrderCreated(event)
	case events.OrderStatusUpdated:
		return h.handleOrderStatusUpdated(event)
	default:
		log.Printf("[ANALYTICS] unknown event type: %s", event.EventType)
		return nil
	}
}

func (h *Handler) handleOrderCreated(event *events.Event) error {
	var payload events.OrderCreatedPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return fmt.Errorf("unmarshal OrderCreated payload: %w", err)
	}

	return h.db.InsertOrderEvent(
		event.EventID,
		event.EventType,
		uint64(payload.OrderID),
		uint64(payload.UserID),
		"NEW",
		event.OccurredAt,
	)
}

func (h *Handler) handleOrderStatusUpdated(event *events.Event) error {
	var payload events.OrderStatusUpdatedPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return fmt.Errorf("unmarshal OrderStatusUpdated payload: %w", err)
	}

	return h.db.InsertOrderEvent(
		event.EventID,
		event.EventType,
		uint64(payload.OrderID),
		0,
		payload.NewStatus,
		event.OccurredAt,
	)
}
