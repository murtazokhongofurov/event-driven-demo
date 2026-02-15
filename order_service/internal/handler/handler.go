package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"

	"github.com/even-driven-demo/order_service/internal/db"
	"github.com/even-driven-demo/order_service/internal/kafka"
	"github.com/even-driven-demo/order_service/internal/pkg/events"
	"github.com/gorilla/mux"
)

// Handler holds dependencies for HTTP handlers.
type Handler struct {
	db       *db.DB
	producer *kafka.Producer
}

// NewHandler creates a new Handler.
func NewHandler(database *db.DB, producer *kafka.Producer) *Handler {
	return &Handler{db: database, producer: producer}
}

// RegisterRoutes registers all routes on the given router.
func (h *Handler) RegisterRoutes(r *mux.Router) {
	r.HandleFunc("/orders", h.CreateOrder).Methods("POST")
	r.HandleFunc("/orders/{id}", h.GetOrder).Methods("GET")
	r.HandleFunc("/orders/{id}/status", h.UpdateOrderStatus).Methods("PATCH")
}

// CreateOrderRequest is the request body for creating an order.
type CreateOrderRequest struct {
	UserID      int64 `json:"user_id"`
	TotalAmount int64 `json:"total_amount"`
}

// UpdateStatusRequest is the request body for updating order status.
type UpdateStatusRequest struct {
	Status string `json:"status"`
}

// CreateOrder handles POST /orders
func (h *Handler) CreateOrder(w http.ResponseWriter, r *http.Request) {
	var req CreateOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid request body"}`, http.StatusBadRequest)
		return
	}

	if req.UserID == 0 || req.TotalAmount == 0 {
		http.Error(w, `{"error":"user_id and total_amount are required"}`, http.StatusBadRequest)
		return
	}

	order, err := h.db.CreateOrder(req.UserID, req.TotalAmount)
	if err != nil {
		log.Printf("[HANDLER] create order error: %v", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	// Publish OrderCreated event
	payload := events.OrderCreatedPayload{
		OrderID:     order.ID,
		UserID:      order.UserID,
		TotalAmount: order.TotalAmount,
		Currency:    order.Currency,
	}
	event, err := events.NewEvent(events.OrderCreated, fmt.Sprintf("order_id:%d", order.ID), payload)
	if err != nil {
		log.Printf("[HANDLER] create event error: %v", err)
	} else {
		if err := h.producer.Publish(context.Background(), event); err != nil {
			log.Printf("[HANDLER] publish event error: %v", err)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(order)
}

// UpdateOrderStatus handles PATCH /orders/{id}/status
func (h *Handler) UpdateOrderStatus(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id, err := strconv.ParseInt(vars["id"], 10, 64)
	if err != nil {
		http.Error(w, `{"error":"invalid order id"}`, http.StatusBadRequest)
		return
	}

	var req UpdateStatusRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid request body"}`, http.StatusBadRequest)
		return
	}

	validStatuses := map[string]bool{"NEW": true, "PAID": true, "SHIPPED": true, "CANCELLED": true}
	if !validStatuses[req.Status] {
		http.Error(w, `{"error":"invalid status, must be one of: NEW, PAID, SHIPPED, CANCELLED"}`, http.StatusBadRequest)
		return
	}

	order, oldStatus, err := h.db.UpdateOrderStatusSafe(id, req.Status)
	if err != nil {
		log.Printf("[HANDLER] update order status error: %v", err)
		http.Error(w, `{"error":"order not found or update failed"}`, http.StatusNotFound)
		return
	}

	// Publish OrderStatusUpdated event
	payload := events.OrderStatusUpdatedPayload{
		OrderID:   order.ID,
		OldStatus: oldStatus,
		NewStatus: order.Status,
		Version:   order.Version,
	}
	event, err := events.NewEvent(events.OrderStatusUpdated, fmt.Sprintf("order_id:%d", order.ID), payload)
	if err != nil {
		log.Printf("[HANDLER] create event error: %v", err)
	} else {
		if err := h.producer.Publish(context.Background(), event); err != nil {
			log.Printf("[HANDLER] publish event error: %v", err)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(order)
}

// GetOrder handles GET /orders/{id}
func (h *Handler) GetOrder(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	id, err := strconv.ParseInt(vars["id"], 10, 64)
	if err != nil {
		http.Error(w, `{"error":"invalid order id"}`, http.StatusBadRequest)
		return
	}

	order, err := h.db.GetOrder(id)
	if err != nil {
		http.Error(w, `{"error":"order not found"}`, http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(order)
}
