package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"

	"github.com/even-driven-demo/notification_service/internal/pkg/events"
)

// Handler processes events for the notification service.
type Handler struct {
	failRate float64
}

// NewHandler creates a new notification handler. failRate (0.0-1.0) simulates failures.
func NewHandler() *Handler {
	failRate := 0.0
	if v := os.Getenv("FAIL_RATE"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			failRate = f
		}
	}
	log.Printf("[NOTIFICATION] fail_rate=%.2f", failRate)
	return &Handler{failRate: failRate}
}

// HandleEvent processes a single event and sends notifications.
func (h *Handler) HandleEvent(ctx context.Context, event *events.Event) error {
	// Simulate failure
	if h.failRate > 0 && rand.Float64() < h.failRate {
		return fmt.Errorf("simulated transient failure for event_id=%s", event.EventID)
	}

	switch event.EventType {
	case events.OrderCreated:
		return h.handleOrderCreated(event)
	case events.OrderStatusUpdated:
		return h.handleOrderStatusUpdated(event)
	default:
		log.Printf("[NOTIFICATION] unknown event type: %s", event.EventType)
		return nil
	}
}

func (h *Handler) handleOrderCreated(event *events.Event) error {
	var payload events.OrderCreatedPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return fmt.Errorf("unmarshal OrderCreated payload: %w", err)
	}

	log.Printf("[EMAIL] user=%d order=%d status=CREATED amount=%d %s",
		payload.UserID, payload.OrderID, payload.TotalAmount, payload.Currency)
	return nil
}

func (h *Handler) handleOrderStatusUpdated(event *events.Event) error {
	var payload events.OrderStatusUpdatedPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return fmt.Errorf("unmarshal OrderStatusUpdated payload: %w", err)
	}

	switch payload.NewStatus {
	case "PAID":
		log.Printf("[SMS] user=N/A order=%d status=PAID", payload.OrderID)
		log.Printf("[EMAIL] user=N/A order=%d status=PAID", payload.OrderID)
	case "SHIPPED":
		log.Printf("[SMS] user=N/A order=%d status=SHIPPED", payload.OrderID)
	default:
		log.Printf("[EMAIL] user=N/A order=%d status=%s", payload.OrderID, payload.NewStatus)
	}

	return nil
}
