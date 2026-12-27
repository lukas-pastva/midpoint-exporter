package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protowire"
)

// staleNaN is the value Prometheus uses to say "this series has ended". Sending it for a series
// that disappeared (a deleted task, a failed collector) ends the line in a graph at once, instead
// of five minutes later.
var staleNaN = math.Float64frombits(0x7ff0000000000002)

// series is one sample ready to be written: sorted labels including __name__, and a value.
type series struct {
	labels []Label
	value  float64
}

func (s series) key() string {
	var buffer bytes.Buffer
	for _, label := range s.labels {
		buffer.WriteString(label.Name)
		buffer.WriteByte(0)
		buffer.WriteString(label.Value)
		buffer.WriteByte(0)
	}
	return buffer.String()
}

// seriesFromFamilies flattens gathered metric families into series and adds the external labels.
// A label the metric already has wins over an external label of the same name.
func seriesFromFamilies(families []*dto.MetricFamily, external []Label) []series {
	var result []series
	add := func(name string, metric *dto.Metric, value float64, extra ...Label) {
		labels := []Label{{"__name__", name}}
		present := map[string]bool{"__name__": true}
		for _, pair := range metric.GetLabel() {
			labels = append(labels, Label{pair.GetName(), pair.GetValue()})
			present[pair.GetName()] = true
		}
		for _, label := range extra {
			labels = append(labels, label)
			present[label.Name] = true
		}
		for _, label := range external {
			if !present[label.Name] {
				labels = append(labels, label)
			}
		}
		sort.Slice(labels, func(i, j int) bool { return labels[i].Name < labels[j].Name })
		result = append(result, series{labels: labels, value: value})
	}
	for _, family := range families {
		name := family.GetName()
		for _, metric := range family.GetMetric() {
			switch family.GetType() {
			case dto.MetricType_COUNTER:
				add(name, metric, metric.GetCounter().GetValue())
			case dto.MetricType_GAUGE:
				add(name, metric, metric.GetGauge().GetValue())
			case dto.MetricType_UNTYPED:
				add(name, metric, metric.GetUntyped().GetValue())
			case dto.MetricType_SUMMARY:
				summary := metric.GetSummary()
				for _, quantile := range summary.GetQuantile() {
					add(name, metric, quantile.GetValue(), Label{"quantile", formatFloat(quantile.GetQuantile())})
				}
				add(name+"_sum", metric, summary.GetSampleSum())
				add(name+"_count", metric, float64(summary.GetSampleCount()))
			case dto.MetricType_HISTOGRAM:
				histogram := metric.GetHistogram()
				for _, bucket := range histogram.GetBucket() {
					add(name+"_bucket", metric, float64(bucket.GetCumulativeCount()), Label{"le", formatFloat(bucket.GetUpperBound())})
				}
				add(name+"_bucket", metric, float64(histogram.GetSampleCount()), Label{"le", "+Inf"})
				add(name+"_sum", metric, histogram.GetSampleSum())
				add(name+"_count", metric, float64(histogram.GetSampleCount()))
			}
		}
	}
	return result
}

func formatFloat(value float64) string { return strconv.FormatFloat(value, 'g', -1, 64) }

// encodeWriteRequest builds a Prometheus remote write 1.0 request body, before compression:
//
//	message WriteRequest { repeated TimeSeries timeseries = 1; }
//	message TimeSeries   { repeated Label labels = 1; repeated Sample samples = 2; }
//	message Label        { string name = 1; string value = 2; }
//	message Sample       { double value = 1; int64 timestamp = 2; }   // milliseconds
//
// Four small messages do not justify generated code and the dependencies that come with it.
func encodeWriteRequest(all []series, timestampMs int64) []byte {
	var request []byte
	for _, one := range all {
		var encoded []byte
		for _, label := range one.labels {
			var pair []byte
			pair = protowire.AppendTag(pair, 1, protowire.BytesType)
			pair = protowire.AppendString(pair, label.Name)
			pair = protowire.AppendTag(pair, 2, protowire.BytesType)
			pair = protowire.AppendString(pair, label.Value)
			encoded = protowire.AppendTag(encoded, 1, protowire.BytesType)
			encoded = protowire.AppendBytes(encoded, pair)
		}
		var sample []byte
		sample = protowire.AppendTag(sample, 1, protowire.Fixed64Type)
		sample = protowire.AppendFixed64(sample, math.Float64bits(one.value))
		sample = protowire.AppendTag(sample, 2, protowire.VarintType)
		sample = protowire.AppendVarint(sample, uint64(timestampMs))
		encoded = protowire.AppendTag(encoded, 2, protowire.BytesType)
		encoded = protowire.AppendBytes(encoded, sample)
		request = protowire.AppendTag(request, 1, protowire.BytesType)
		request = protowire.AppendBytes(request, encoded)
	}
	return request
}

// RemoteWriteConfig says where and how to push.
type RemoteWriteConfig struct {
	URL         string
	Username    string
	Password    string
	BearerToken string
	Headers     []Label
	Labels      []Label
	QueueSize   int
}

type batch struct {
	body    []byte // snappy compressed WriteRequest
	samples int
}

// RemoteWriter pushes what the registry holds to a Prometheus remote write receiver.
//
// This is for a midPoint that Prometheus cannot reach, typically in a DMZ: the exporter sits next
// to midPoint and opens the connection outwards. Batches wait in a bounded queue while the
// receiver is unreachable and are sent oldest first, so a short outage leaves no gap.
type RemoteWriter struct {
	config   RemoteWriteConfig
	gatherer prometheus.Gatherer
	http     *http.Client
	metrics  *selfMetrics
	logger   *slog.Logger

	// retryDelay is the wait after the first failed request; it doubles up to two minutes.
	retryDelay time.Duration

	mu       sync.Mutex
	queue    []batch
	previous map[string]series
	wake     chan struct{}
}

func NewRemoteWriter(config RemoteWriteConfig, gatherer prometheus.Gatherer, client *http.Client, metrics *selfMetrics, logger *slog.Logger) *RemoteWriter {
	if config.QueueSize < 1 {
		config.QueueSize = 1
	}
	return &RemoteWriter{
		config: config, gatherer: gatherer, http: client, metrics: metrics, logger: logger,
		retryDelay: 5 * time.Second, previous: map[string]series{}, wake: make(chan struct{}, 1),
	}
}

// Snapshot gathers the current metrics and queues them as one batch.
func (w *RemoteWriter) Snapshot(now time.Time) {
	families, err := w.gatherer.Gather()
	if err != nil {
		// Gather returns what it could collect together with the error.
		w.logger.Warn("gathering metrics for remote write", "error", firstLine(err.Error()))
	}
	current := seriesFromFamilies(families, w.config.Labels)

	w.mu.Lock()
	seen := make(map[string]series, len(current))
	for _, one := range current {
		seen[one.key()] = one
	}
	for key, gone := range w.previous {
		if _, still := seen[key]; !still {
			current = append(current, series{labels: gone.labels, value: staleNaN})
		}
	}
	w.previous = seen
	if len(current) == 0 {
		w.mu.Unlock()
		return
	}
	body := snappy.Encode(nil, encodeWriteRequest(current, now.UnixMilli()))
	w.queue = append(w.queue, batch{body: body, samples: len(current)})
	for len(w.queue) > w.config.QueueSize {
		w.metrics.pushDropped.Add(float64(w.queue[0].samples))
		w.queue = w.queue[1:]
	}
	w.metrics.pushQueue.Set(float64(len(w.queue)))
	w.mu.Unlock()

	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Run sends queued batches until the context ends.
func (w *RemoteWriter) Run(ctx context.Context) {
	const maxDelay = 2 * time.Minute
	delay := w.retryDelay
	failing := false
	for {
		next, ok := w.peek()
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-w.wake:
				continue
			}
		}
		retry, err := w.send(ctx, next)
		switch {
		case err == nil:
			w.pop()
			w.metrics.pushRequests.WithLabelValues("success").Inc()
			w.metrics.pushSamples.Add(float64(next.samples))
			w.metrics.pushLast.Set(float64(time.Now().UnixMilli()) / 1000)
			if failing {
				w.logger.Info("remote write recovered")
			}
			failing, delay = false, w.retryDelay
		case !retry:
			// The receiver understood the request and refused it; sending it again cannot help.
			w.pop()
			w.metrics.pushRequests.WithLabelValues("rejected").Inc()
			w.metrics.pushDropped.Add(float64(next.samples))
			w.logger.Error("remote write rejected, batch dropped", "error", firstLine(err.Error()))
		default:
			w.metrics.pushRequests.WithLabelValues("retry").Inc()
			if !failing {
				w.logger.Warn("remote write failed, will retry", "error", firstLine(err.Error()))
			}
			failing = true
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
			if delay *= 2; delay > maxDelay {
				delay = maxDelay
			}
		}
	}
}

// Flush sends what is queued, once, without retrying. Used on shutdown.
func (w *RemoteWriter) Flush(ctx context.Context) {
	for {
		next, ok := w.peek()
		if !ok {
			return
		}
		if _, err := w.send(ctx, next); err != nil {
			return
		}
		w.pop()
	}
}

func (w *RemoteWriter) peek() (batch, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.queue) == 0 {
		return batch{}, false
	}
	return w.queue[0], true
}

func (w *RemoteWriter) pop() {
	w.mu.Lock()
	if len(w.queue) > 0 {
		w.queue = w.queue[1:]
	}
	w.metrics.pushQueue.Set(float64(len(w.queue)))
	w.mu.Unlock()
}

// send posts one batch. The first result tells whether a failure is worth retrying.
func (w *RemoteWriter) send(ctx context.Context, one batch) (bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, w.config.URL, bytes.NewReader(one.body))
	if err != nil {
		return false, err
	}
	request.Header.Set("Content-Type", "application/x-protobuf")
	request.Header.Set("Content-Encoding", "snappy")
	request.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
	request.Header.Set("User-Agent", "midpoint-exporter/"+version)
	for _, header := range w.config.Headers {
		request.Header.Set(header.Name, header.Value)
	}
	switch {
	case w.config.BearerToken != "":
		request.Header.Set("Authorization", "Bearer "+w.config.BearerToken)
	case w.config.Username != "":
		request.SetBasicAuth(w.config.Username, w.config.Password)
	}
	answer, err := w.http.Do(request)
	if err != nil {
		return true, sanitize(err)
	}
	defer answer.Body.Close()
	message, _ := io.ReadAll(io.LimitReader(answer.Body, 2048))
	switch {
	case answer.StatusCode/100 == 2:
		return false, nil
	case answer.StatusCode == http.StatusTooManyRequests || answer.StatusCode >= 500:
		return true, fmt.Errorf("receiver answered %d: %s", answer.StatusCode, bytes.TrimSpace(message))
	default:
		return false, fmt.Errorf("receiver answered %d: %s", answer.StatusCode, bytes.TrimSpace(message))
	}
}
