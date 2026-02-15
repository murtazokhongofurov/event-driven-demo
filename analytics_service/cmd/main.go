package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/even-driven-demo/analytics_service/internal/db"
	"github.com/even-driven-demo/analytics_service/internal/dedupe"
	"github.com/even-driven-demo/analytics_service/internal/handler"
	"github.com/even-driven-demo/analytics_service/internal/kafka"
	"github.com/even-driven-demo/analytics_service/internal/metrics"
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

	clickhouseAddr := getEnv("CLICKHOUSE_ADDR", "localhost:9000")
	clickhouseUser := getEnv("CLICKHOUSE_USER", "default")
	clickhousePass := getEnv("CLICKHOUSE_PASSWORD", "")
	clickhouseDB := getEnv("CLICKHOUSE_DB", "default")
	kafkaBrokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	redisAddr := getEnv("REDIS_ADDR", "localhost:6379")

	chDB, err := db.NewClickHouseDB(clickhouseAddr, clickhouseUser, clickhousePass, clickhouseDB)
	if err != nil {
		log.Fatalf("[ANALYTICS-SERVICE] failed to connect ClickHouse: %v", err)
	}
	defer chDB.Close()

	dedup := dedupe.NewDeduplicator(redisAddr)
	defer dedup.Close()

	dlq := kafka.NewDLQProducer([]string{kafkaBrokers}, "orders.dlq")
	defer dlq.Close()

	m := metrics.NewMetrics("analytics-service")

	h := handler.NewHandler(chDB)

	consumer := kafka.NewConsumer(
		[]string{kafkaBrokers},
		"orders.events",
		"analytics-service-group",
		"analytics-service",
		dedup, dlq, m,
	)
	defer consumer.Close()

	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Println("[ANALYTICS-SERVICE] shutting down...")
		cancel()
	}()

	consumer.Start(ctx, h.HandleEvent)
}
