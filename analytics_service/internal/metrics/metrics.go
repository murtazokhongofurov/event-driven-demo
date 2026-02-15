package metrics

import (
	"log"
	"sync"
	"time"
)

// Metrics provides simple in-memory counters for observability.
type Metrics struct {
	mu             sync.Mutex
	processedCount int64
	retryCount     int64
	dlqCount       int64
	totalLatency   time.Duration
	latencySamples int64
	consumerName   string
}

// NewMetrics creates a new Metrics instance and starts periodic logging.
func NewMetrics(consumerName string) *Metrics {
	m := &Metrics{consumerName: consumerName}
	go m.reportLoop()
	return m
}

// IncrProcessed increments the processed counter.
func (m *Metrics) IncrProcessed() {
	m.mu.Lock()
	m.processedCount++
	m.mu.Unlock()
}

// IncrRetry increments the retry counter.
func (m *Metrics) IncrRetry() {
	m.mu.Lock()
	m.retryCount++
	m.mu.Unlock()
}

// IncrDLQ increments the DLQ counter.
func (m *Metrics) IncrDLQ() {
	m.mu.Lock()
	m.dlqCount++
	m.mu.Unlock()
}

// RecordLatency records a processing latency measurement.
func (m *Metrics) RecordLatency(d time.Duration) {
	m.mu.Lock()
	m.totalLatency += d
	m.latencySamples++
	m.mu.Unlock()
}

func (m *Metrics) reportLoop() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		m.mu.Lock()
		avgLatency := time.Duration(0)
		if m.latencySamples > 0 {
			avgLatency = m.totalLatency / time.Duration(m.latencySamples)
		}
		log.Printf("[METRICS:%s] processed=%d retry=%d dlq=%d avg_latency=%v",
			m.consumerName, m.processedCount, m.retryCount, m.dlqCount, avgLatency)
		m.mu.Unlock()
	}
}
