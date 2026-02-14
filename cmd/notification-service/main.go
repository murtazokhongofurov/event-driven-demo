package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/even-driven-demo/internal/dedupe"
	"github.com/even-driven-demo/internal/kafka"
	"github.com/even-driven-demo/internal/metrics"
	"github.com/even-driven-demo/internal/notificationservice"
)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Println("[NOTIFICATION-SERVICE] starting...")

	// Config from env
	kafkaBrokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	redisAddr := getEnv("REDIS_ADDR", "localhost:6379")

	// Setup dedup
	dedup := dedupe.NewDeduplicator(redisAddr)
	defer dedup.Close()

	// Setup DLQ producer
	dlq := kafka.NewDLQProducer([]string{kafkaBrokers}, "orders.dlq")
	defer dlq.Close()

	// Setup metrics
	m := metrics.NewMetrics("notification-service")

	// Setup handler
	handler := notificationservice.NewHandler()

	// Setup consumer
	consumer := kafka.NewConsumer(
		[]string{kafkaBrokers},
		"orders.events",
		"notification-service-group",
		"notification-service",
		dedup, dlq, m,
	)
	defer consumer.Close()

	// Graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Println("[NOTIFICATION-SERVICE] shutting down...")
		cancel()
	}()

	// Start consuming
	consumer.Start(ctx, handler.HandleEvent)
}
