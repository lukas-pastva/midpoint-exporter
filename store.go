package main

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Sample is one series produced by a collector.
type Sample struct {
	Name    string
	Help    string
	Counter bool // a counter that midPoint keeps; everything else is a gauge
	Labels  []Label
	Value   float64
}

// Label is one label of a sample.
type Label struct{ Name, Value string }

func gauge(name, help string, value float64, labels ...string) Sample {
	return Sample{Name: name, Help: help, Value: value, Labels: pairs(labels)}
}

func counter(name, help string, value float64, labels ...string) Sample {
	return Sample{Name: name, Help: help, Counter: true, Value: value, Labels: pairs(labels)}
}

func pairs(flat []string) []Label {
	labels := make([]Label, 0, len(flat)/2)
	for index := 0; index+1 < len(flat); index += 2 {
		labels = append(labels, Label{flat[index], flat[index+1]})
	}
	return labels
}

// Store keeps the last result of every collector and serves it to Prometheus.
//
// The collectors run on their own schedule, not on scrape: one round costs midPoint dozens of
// requests, and in push mode there is no scrape at all. When a collector fails its series are
// removed, so that a dashboard shows a gap and not the last value that happened to be read.
type Store struct {
	mu     sync.RWMutex
	groups map[string][]Sample
}

func NewStore() *Store { return &Store{groups: map[string][]Sample{}} }

func (s *Store) Set(group string, samples []Sample) {
	s.mu.Lock()
	s.groups[group] = samples
	s.mu.Unlock()
}

func (s *Store) Drop(group string) {
	s.mu.Lock()
	delete(s.groups, group)
	s.mu.Unlock()
}

// Describe sends nothing: the set of metrics depends on what midPoint returns.
func (s *Store) Describe(chan<- *prometheus.Desc) {}

func (s *Store) Collect(out chan<- prometheus.Metric) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	groups := make([]string, 0, len(s.groups))
	for group := range s.groups {
		groups = append(groups, group)
	}
	sort.Strings(groups)
	seen := map[string]bool{}
	for _, group := range groups {
		for _, sample := range s.groups[group] {
			names := make([]string, len(sample.Labels))
			values := make([]string, len(sample.Labels))
			key := sample.Name
			for index, label := range sample.Labels {
				names[index], values[index] = label.Name, label.Value
				key += "\x00" + label.Name + "\x00" + label.Value
			}
			if seen[key] {
				continue // the registry refuses a duplicate series and would fail the whole scrape
			}
			seen[key] = true
			kind := prometheus.GaugeValue
			if sample.Counter {
				kind = prometheus.CounterValue
			}
			metric, err := prometheus.NewConstMetric(prometheus.NewDesc(sample.Name, sample.Help, names, nil), kind, sample.Value, values...)
			if err != nil {
				continue
			}
			out <- metric
		}
	}
}

// Collector reads one area of midPoint.
type Collector interface {
	Name() string
	Collect(ctx context.Context) ([]Sample, error)
}

// selfMetrics are the exporter's metrics about itself.
type selfMetrics struct {
	success      *prometheus.GaugeVec
	duration     *prometheus.GaugeVec
	lastSuccess  *prometheus.GaugeVec
	requests     *prometheus.CounterVec
	authFailures prometheus.Counter
	authPaused   prometheus.GaugeFunc
	pushRequests *prometheus.CounterVec
	pushSamples  prometheus.Counter
	pushDropped  prometheus.Counter
	pushQueue    prometheus.Gauge
	pushLast     prometheus.Gauge
}

func newSelfMetrics(registry prometheus.Registerer, client *Client) *selfMetrics {
	m := &selfMetrics{
		success: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "midpoint_exporter_collector_success",
			Help: "1 if the last run of the collector succeeded, 0 if it failed. The series of a failed collector are not exported.",
		}, []string{"collector"}),
		duration: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "midpoint_exporter_collector_duration_seconds",
			Help: "Duration of the last run of the collector.",
		}, []string{"collector"}),
		lastSuccess: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "midpoint_exporter_collector_last_success_timestamp_seconds",
			Help: "Time of the last successful run of the collector. Absent until it has succeeded once.",
		}, []string{"collector"}),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "midpoint_exporter_http_requests_total",
			Help: "Requests the exporter sent to midPoint, by collector and HTTP status (error = no answer). This is what monitoring costs midPoint.",
		}, []string{"collector", "code"}),
		authFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "midpoint_exporter_authentication_failures_total",
			Help: "Times midPoint refused the credentials of the exporter (HTTP 401).",
		}),
		pushRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "midpoint_exporter_remote_write_requests_total",
			Help: "Remote write requests by result: success, retry (will be sent again) or rejected (refused by the receiver, dropped).",
		}, []string{"result"}),
		pushSamples: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "midpoint_exporter_remote_write_samples_total",
			Help: "Samples the remote write receiver accepted.",
		}),
		pushDropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "midpoint_exporter_remote_write_dropped_samples_total",
			Help: "Samples dropped because the receiver rejected them or the queue was full.",
		}),
		pushQueue: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "midpoint_exporter_remote_write_queue_length",
			Help: "Batches waiting to be sent to the remote write receiver.",
		}),
		pushLast: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "midpoint_exporter_remote_write_last_success_timestamp_seconds",
			Help: "Time of the last remote write request the receiver accepted.",
		}),
	}
	m.authPaused = prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "midpoint_exporter_authentication_paused",
		Help: "1 while the exporter holds back authenticated requests after a 401, so that it does not lock its own account.",
	}, func() float64 {
		paused, _ := client.AuthPaused()
		return boolFloat(paused)
	})
	info := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "midpoint_exporter_build_info",
		Help: "Version of the exporter.",
	}, []string{"version"})
	info.WithLabelValues(version).Set(1)
	registry.MustRegister(m.success, m.duration, m.lastSuccess, m.requests, m.authFailures, m.authPaused, info)
	client.onRequest = func(collector, code string) { m.requests.WithLabelValues(collector, code).Inc() }
	client.onAuthFailure = m.authFailures.Inc
	return m
}

func (m *selfMetrics) registerPush(registry prometheus.Registerer) {
	registry.MustRegister(m.pushRequests, m.pushSamples, m.pushDropped, m.pushQueue, m.pushLast)
}

// scheduled is a collector with its own interval.
type scheduled struct {
	collector Collector
	every     time.Duration
	next      time.Time
}

// Runner runs the collectors that are due and stores what they return.
type Runner struct {
	store   *Store
	metrics *selfMetrics
	jobs    []*scheduled
	logger  *slog.Logger
	now     func() time.Time
	failing map[string]string
}

func NewRunner(store *Store, metrics *selfMetrics, logger *slog.Logger) *Runner {
	return &Runner{store: store, metrics: metrics, logger: logger, now: time.Now, failing: map[string]string{}}
}

func (r *Runner) Add(collector Collector, every time.Duration) {
	r.jobs = append(r.jobs, &scheduled{collector: collector, every: every})
	r.metrics.success.WithLabelValues(collector.Name()).Set(0)
}

// RunDue runs every collector whose interval has passed.
func (r *Runner) RunDue(ctx context.Context) {
	for _, job := range r.jobs {
		now := r.now()
		if now.Before(job.next) {
			continue
		}
		// A little slack, so that a collector with the same interval as the main loop is not
		// skipped every other round because the previous round took a few milliseconds.
		job.next = now.Add(job.every - time.Second)
		name := job.collector.Name()
		samples, err := job.collector.Collect(ctx)
		if ctx.Err() != nil {
			// The exporter is shutting down. What this collector returned says nothing about
			// midPoint: keep the last state, and let the collector run again next time.
			job.next = now
			return
		}
		r.metrics.duration.WithLabelValues(name).Set(r.now().Sub(now).Seconds())
		if err != nil {
			// A collector may return what it managed to read together with the error.
			if len(samples) > 0 {
				r.store.Set(name, samples)
			} else {
				r.store.Drop(name)
			}
			r.metrics.success.WithLabelValues(name).Set(0)
			// The same failure is logged once, not every minute.
			if message := firstLine(err.Error()); r.failing[name] != message {
				r.failing[name] = message
				level := slog.LevelError
				if errors.Is(err, ErrAuthPaused) {
					level = slog.LevelWarn
				}
				r.logger.Log(ctx, level, "collector failed", "collector", name, "error", message)
			}
			continue
		}
		if _, was := r.failing[name]; was {
			delete(r.failing, name)
			r.logger.Info("collector recovered", "collector", name)
		}
		r.store.Set(name, samples)
		r.metrics.success.WithLabelValues(name).Set(1)
		r.metrics.lastSuccess.WithLabelValues(name).Set(float64(r.now().UnixMilli()) / 1000)
	}
}

func firstLine(message string) string {
	if index := strings.IndexByte(message, '\n'); index >= 0 {
		message = message[:index]
	}
	if len(message) > 300 {
		message = message[:300] + "..."
	}
	return message
}
