package main

import (
	"log"
	"net/http"
	"os"

	"github.com/even-driven-demo/internal/kafka"
	"github.com/even-driven-demo/internal/orderservice"
	"github.com/gorilla/mux"
)

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Println("[ORDER-SERVICE] starting...")

	// Config from env
	pgDSN := getEnv("POSTGRES_DSN", "postgres://postgres:postgres@localhost:5432/orders?sslmode=disable")
	kafkaBrokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	port := getEnv("PORT", "8080")

	// Connect to PostgreSQL
	db, err := orderservice.NewDB(pgDSN)
	if err != nil {
		log.Fatalf("[ORDER-SERVICE] failed to connect DB: %v", err)
	}
	defer db.Close()

	// Create Kafka producer
	producer := kafka.NewProducer([]string{kafkaBrokers}, "orders.events")
	defer producer.Close()

	// Setup HTTP routes
	handler := orderservice.NewHandler(db, producer)
	r := mux.NewRouter()
	handler.RegisterRoutes(r)

	log.Printf("[ORDER-SERVICE] listening on :%s", port)
	if err := http.ListenAndServe(":"+port, r); err != nil {
		log.Fatalf("[ORDER-SERVICE] server error: %v", err)
	}
}
