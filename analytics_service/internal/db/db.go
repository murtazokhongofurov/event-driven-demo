package db

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

// ClickHouseDB wraps the ClickHouse connection.
type ClickHouseDB struct {
	conn clickhouse.Conn
}

// NewClickHouseDB connects to ClickHouse and ensures the table exists.
func NewClickHouseDB(addr, user, password, database string) (*ClickHouseDB, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{
			Database: database,
			Username: user,
			Password: password,
		},
		Settings: clickhouse.Settings{
			"max_execution_time": 60,
		},
		DialTimeout:  5 * time.Second,
		MaxOpenConns: 5,
		MaxIdleConns: 5,
	})
	if err != nil {
		return nil, fmt.Errorf("clickhouse open: %w", err)
	}

	for i := 0; i < 30; i++ {
		if err := conn.Ping(context.TODO()); err == nil {
			break
		}
		log.Printf("[CLICKHOUSE] waiting for ClickHouse... (%d/30)", i+1)
		time.Sleep(time.Second)
	}

	d := &ClickHouseDB{conn: conn}
	if err := d.migrate(); err != nil {
		return nil, err
	}
	return d, nil
}

func (d *ClickHouseDB) migrate() error {
	query := `
	CREATE TABLE IF NOT EXISTS order_events (
		event_id   UUID,
		event_type String,
		order_id   UInt64,
		user_id    UInt64,
		status     String,
		occurred_at DateTime,
		ingested_at DateTime DEFAULT now()
	) ENGINE = MergeTree()
	ORDER BY (occurred_at, event_id)
	`
	if err := d.conn.Exec(context.TODO(), query); err != nil {
		return fmt.Errorf("clickhouse migrate: %w", err)
	}
	log.Println("[CLICKHOUSE] migration complete")
	return nil
}

// InsertOrderEvent inserts an analytics event row.
func (d *ClickHouseDB) InsertOrderEvent(eventID, eventType string, orderID, userID uint64, status string, occurredAt time.Time) error {
	query := `INSERT INTO order_events (event_id, event_type, order_id, user_id, status, occurred_at) VALUES (?, ?, ?, ?, ?, ?)`
	if err := d.conn.Exec(context.TODO(), query, eventID, eventType, orderID, userID, status, occurredAt); err != nil {
		return fmt.Errorf("insert order event: %w", err)
	}
	return nil
}

// Close closes the ClickHouse connection.
func (d *ClickHouseDB) Close() error {
	return d.conn.Close()
}
