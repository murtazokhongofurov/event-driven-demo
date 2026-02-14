package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/even-driven-demo/internal/analyticsservice"
	"github.com/even-driven-demo/internal/dedupe"
	"github.com/even-driven-demo/internal/kafka"
	"github.com/even-driven-demo/internal/metrics"
)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Println("[ANALYTICS-SERVICE] starting...")

	// Config from env
	clickhouseAddr := getEnv("CLICKHOUSE_ADDR", "localhost:9000")
	kafkaBrokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	redisAddr := getEnv("REDIS_ADDR", "localhost:6379")

	// Connect to ClickHouse
	chDB, err := analyticsservice.NewClickHouseDB(clickhouseAddr)
	if err != nil {
		log.Fatalf("[ANALYTICS-SERVICE] failed to connect ClickHouse: %v", err)
	}
	defer chDB.Close()

	// Setup dedup
	dedup := dedupe.NewDeduplicator(redisAddr)
	defer dedup.Close()

	// Setup DLQ producer
	dlq := kafka.NewDLQProducer([]string{kafkaBrokers}, "orders.dlq")
	defer dlq.Close()

	// Setup metrics
	m := metrics.NewMetrics("analytics-service")

	// Setup handler
	handler := analyticsservice.NewHandler(chDB)

	// Setup consumer
	consumer := kafka.NewConsumer(
		[]string{kafkaBrokers},
		"orders.events",
		"analytics-service-group",
		"analytics-service",
		dedup, dlq, m,
	)
	defer consumer.Close()

	// Graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Println("[ANALYTICS-SERVICE] shutting down...")
		cancel()
	}()

	// Start consuming
	consumer.Start(ctx, handler.HandleEvent)
}
