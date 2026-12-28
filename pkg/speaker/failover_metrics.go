// Copyright 2024 The MetalLB Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	failoverDurationSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "metallb",
		Subsystem: "speaker",
		Name:      "failover_duration_seconds",
		Help:      "Duration of the last observed failover event in seconds",
	})
	failoverCountTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "metallb",
		Subsystem: "speaker",
		Name:      "failover_count_total",
		Help:      "Total number of observed failover events",
	})
	failoverAvgDurationSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "metallb",
		Subsystem: "speaker",
		Name:      "failover_avg_duration_seconds",
		Help:      "Rolling average failover duration in seconds",
	})
)

func init() {
	prometheus.MustRegister(failoverDurationSeconds, failoverCountTotal, failoverAvgDurationSeconds)
}

// FailoverMetrics tracks failover latency measurements
type FailoverMetrics struct {
	mu            sync.RWMutex
	events        []time.Duration
	TotalDuration time.Duration
}

// NewFailoverMetrics creates a new FailoverMetrics instance
func NewFailoverMetrics() *FailoverMetrics {
	return &FailoverMetrics{}
}

// RecordFailover records a failover event with its duration
func (f *FailoverMetrics) Record(duration time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.events = append(f.events, duration)
	f.TotalDuration += duration

	// Keep last 100 events for rolling average
	if len(f.events) > 100 {
		f.events = f.events[1:]
	}

	failoverDurationSeconds.Set(duration.Seconds())
	failoverCountTotal.Inc()

	if len(f.events) > 0 {
		var total time.Duration
		for _, e := range f.events {
			total += e
		}
		failoverAvgDurationSeconds.Set(total.Seconds() / float64(len(f.events)))
	}
}

// FailoverEvent represents a raw failover observation
type FailoverEvent struct {
	Timestamp     time.Time `json:"timestamp"`
	FromIP        string    `json:"from_ip"`
	ToIP          string    `json:"to_ip"`
	LatencySeconds float64  `json:"latency_seconds"`
	Reason        string    `json:"reason,omitempty"`
}

// ParseFailoverEvent parses JSON-encoded failover event
func ParseFailoverEvent(jsonData []byte) (*FailoverEvent, error) {
	var e FailoverEvent
	if err := json.Unmarshal(jsonData, &e); err != nil {
		return nil, fmt.Errorf("parsing failover event: %w", err)
	}
	return &e, nil
}

// MetricsHandler returns an HTTP handler for Prometheus metrics
func MetricsHandler() http.Handler {
	return http.Handler(func(w http.ResponseWriter, r *http.Request) {
		promhttp.Handler().ServeHTTP(w, r)
	})
}