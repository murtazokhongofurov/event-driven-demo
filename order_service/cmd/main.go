package main

import (
	"log"
	"net/http"
	"os"

	"github.com/even-driven-demo/order_service/internal/db"
	"github.com/even-driven-demo/order_service/internal/handler"
	"github.com/even-driven-demo/order_service/internal/kafka"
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

	pgDSN := getEnv("POSTGRES_DSN", "postgres://postgres:postgres@localhost:5432/orders?sslmode=disable")
	kafkaBrokers := getEnv("KAFKA_BROKERS", "localhost:9092")
	port := getEnv("PORT", "8080")

	database, err := db.NewDB(pgDSN)
	if err != nil {
		log.Fatalf("[ORDER-SERVICE] failed to connect DB: %v", err)
	}
	defer database.Close()

	producer := kafka.NewProducer([]string{kafkaBrokers}, "orders.events")
	defer producer.Close()

	h := handler.NewHandler(database, producer)
	r := mux.NewRouter()
	h.RegisterRoutes(r)

	log.Printf("[ORDER-SERVICE] listening on :%s", port)
	if err := http.ListenAndServe(":"+port, r); err != nil {
		log.Fatalf("[ORDER-SERVICE] server error: %v", err)
	}
}
