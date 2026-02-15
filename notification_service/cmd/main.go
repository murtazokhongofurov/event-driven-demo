package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/even-driven-demo/notification_service/internal/dedupe"
	"github.com/even-driven-demo/notification_service/internal/handler"
	"github.com/even-driven-demo/notification_service/internal/kafka"
	"github.com/even-driven-demo/notification_service/internal/metrics"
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

	kafkaBrokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	redisAddr := getEnv("REDIS_ADDR", "localhost:6379")

	dedup := dedupe.NewDeduplicator(redisAddr)
	defer dedup.Close()

	dlq := kafka.NewDLQProducer([]string{kafkaBrokers}, "orders.dlq")
	defer dlq.Close()

	m := metrics.NewMetrics("notification-service")

	h := handler.NewHandler()

	consumer := kafka.NewConsumer(
		[]string{kafkaBrokers},
		"orders.events",
		"notification-service-group",
		"notification-service",
		dedup, dlq, m,
	)
	defer consumer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Println("[NOTIFICATION-SERVICE] shutting down...")
		cancel()
	}()

	consumer.Start(ctx, h.HandleEvent)
}
