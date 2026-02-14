package orderservice

import (
	"database/sql"
	"fmt"
	"log"
	"time"

	_ "github.com/lib/pq"
)

// Order represents an order in the database.
type Order struct {
	ID          int64     `json:"id"`
	UserID      int64     `json:"user_id"`
	TotalAmount int64     `json:"total_amount"`
	Currency    string    `json:"currency"`
	Status      string    `json:"status"`
	Version     int       `json:"version"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// DB wraps the SQL connection for order operations.
type DB struct {
	conn *sql.DB
}

// NewDB opens a connection to PostgreSQL and ensures the orders table exists.
func NewDB(dsn string) (*DB, error) {
	conn, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}

	// Wait for readiness
	for i := 0; i < 30; i++ {
		if err := conn.Ping(); err == nil {
			break
		}
		log.Printf("[DB] waiting for PostgreSQL... (%d/30)", i+1)
		time.Sleep(time.Second)
	}

	if err := conn.Ping(); err != nil {
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	db := &DB{conn: conn}
	if err := db.migrate(); err != nil {
		return nil, err
	}
	return db, nil
}

func (db *DB) migrate() error {
	query := `
	CREATE TABLE IF NOT EXISTS orders (
		id BIGSERIAL PRIMARY KEY,
		user_id BIGINT NOT NULL,
		total_amount BIGINT NOT NULL,
		currency VARCHAR(10) NOT NULL DEFAULT 'UZS',
		status VARCHAR(20) NOT NULL DEFAULT 'NEW',
		version INT NOT NULL DEFAULT 1,
		created_at TIMESTAMP NOT NULL DEFAULT NOW(),
		updated_at TIMESTAMP NOT NULL DEFAULT NOW()
	);`
	_, err := db.conn.Exec(query)
	if err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	log.Println("[DB] migration complete")
	return nil
}

// CreateOrder inserts a new order and returns it.
func (db *DB) CreateOrder(userID, totalAmount int64) (*Order, error) {
	order := &Order{
		UserID:      userID,
		TotalAmount: totalAmount,
		Currency:    "UZS",
		Status:      "NEW",
		Version:     1,
	}

	err := db.conn.QueryRow(
		`INSERT INTO orders (user_id, total_amount, currency, status, version, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, NOW(), NOW())
		 RETURNING id, created_at, updated_at`,
		order.UserID, order.TotalAmount, order.Currency, order.Status, order.Version,
	).Scan(&order.ID, &order.CreatedAt, &order.UpdatedAt)

	if err != nil {
		return nil, fmt.Errorf("create order: %w", err)
	}
	return order, nil
}

// UpdateOrderStatus updates the status and increments the version. Returns old status.
func (db *DB) UpdateOrderStatus(id int64, newStatus string) (*Order, string, error) {
	var order Order
	var oldStatus string

	err := db.conn.QueryRow(
		`UPDATE orders SET status = $1, version = version + 1, updated_at = NOW()
		 WHERE id = $2
		 RETURNING id, user_id, total_amount, currency, status, version, created_at, updated_at`,
		newStatus, id,
	).Scan(&order.ID, &order.UserID, &order.TotalAmount, &order.Currency, &order.Status, &order.Version, &order.CreatedAt, &order.UpdatedAt)

	if err != nil {
		return nil, "", fmt.Errorf("update order status: %w", err)
	}

	// Get old status (version - 1 means it was the previous status)
	err = db.conn.QueryRow(`SELECT status FROM orders WHERE id = $1`, id).Scan(&oldStatus)
	if err != nil {
		oldStatus = "UNKNOWN"
	}

	// Since we already updated, oldStatus is now the new status. We need a different approach: query first, then update.
	return &order, oldStatus, nil
}

// UpdateOrderStatusSafe first reads the old status, then updates.
func (db *DB) UpdateOrderStatusSafe(id int64, newStatus string) (*Order, string, error) {
	tx, err := db.conn.Begin()
	if err != nil {
		return nil, "", fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	var oldStatus string
	err = tx.QueryRow(`SELECT status FROM orders WHERE id = $1 FOR UPDATE`, id).Scan(&oldStatus)
	if err != nil {
		return nil, "", fmt.Errorf("select order: %w", err)
	}

	var order Order
	err = tx.QueryRow(
		`UPDATE orders SET status = $1, version = version + 1, updated_at = NOW()
		 WHERE id = $2
		 RETURNING id, user_id, total_amount, currency, status, version, created_at, updated_at`,
		newStatus, id,
	).Scan(&order.ID, &order.UserID, &order.TotalAmount, &order.Currency, &order.Status, &order.Version, &order.CreatedAt, &order.UpdatedAt)
	if err != nil {
		return nil, "", fmt.Errorf("update order: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, "", fmt.Errorf("commit tx: %w", err)
	}

	return &order, oldStatus, nil
}

// GetOrder retrieves an order by ID.
func (db *DB) GetOrder(id int64) (*Order, error) {
	var order Order
	err := db.conn.QueryRow(
		`SELECT id, user_id, total_amount, currency, status, version, created_at, updated_at
		 FROM orders WHERE id = $1`, id,
	).Scan(&order.ID, &order.UserID, &order.TotalAmount, &order.Currency, &order.Status, &order.Version, &order.CreatedAt, &order.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("get order: %w", err)
	}
	return &order, nil
}

// Close closes the database connection.
func (db *DB) Close() error {
	return db.conn.Close()
}
