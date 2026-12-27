package main

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"
)

// actuatorCollector reads the Micrometer meters of midPoint: JVM, Tomcat, process and system.
//
// midPoint ships Spring Boot Actuator with the metrics endpoint but without a Prometheus
// registry, so there is no /actuator/prometheus to scrape. /actuator/metrics lists the meter
// names and /actuator/metrics/<name> returns one meter, which makes one request per meter.
// The names are converted the way Micrometer's Prometheus registry would name them, with a
// prefix that says whose JVM this is: jvm.memory.used becomes midpoint_jvm_memory_used_bytes.
type actuatorCollector struct {
	client *Client
	prefix string
	// meters to read: nil means the default selection, "all" every meter midPoint lists
	meters []string
	// tags to break a meter down by: meter name -> tag name
	breakdown map[string]string
}

func (actuatorCollector) Name() string { return "actuator" }

// defaultMeters is what the dashboards and alerts use. Every meter costs midPoint one request
// per round, so the list is a selection, not everything.
var defaultMeters = []string{
	"process.cpu.usage", "process.uptime", "process.start.time", "process.files.open", "process.files.max",
	"system.cpu.usage", "system.cpu.count", "system.load.average.1m",
	"disk.free", "disk.total",
	"jvm.memory.used", "jvm.memory.committed", "jvm.memory.max", "jvm.memory.usage.after.gc",
	"jvm.gc.pause", "jvm.gc.overhead", "jvm.gc.live.data.size", "jvm.gc.max.data.size",
	"jvm.gc.memory.allocated", "jvm.gc.memory.promoted",
	"jvm.threads.live", "jvm.threads.daemon", "jvm.threads.peak", "jvm.classes.loaded",
	"tomcat.global.request", "tomcat.global.request.max", "tomcat.global.error",
	"tomcat.global.sent", "tomcat.global.received",
	"tomcat.threads.busy", "tomcat.threads.current", "tomcat.threads.config.max",
	"tomcat.connections.current", "tomcat.connections.keepalive.current", "tomcat.connections.config.max",
	"tomcat.sessions.active.current", "tomcat.sessions.active.max", "tomcat.sessions.created",
	"tomcat.sessions.expired", "tomcat.sessions.rejected",
}

// defaultBreakdown: memory is useful only split into heap and non-heap.
var defaultBreakdown = map[string]string{
	"jvm.memory.used":      "area",
	"jvm.memory.committed": "area",
	"jvm.memory.max":       "area",
}

func (c actuatorCollector) Collect(ctx context.Context) ([]Sample, error) {
	index, err := c.client.GetJSON(ctx, "actuator", "/actuator/metrics")
	if err != nil {
		return nil, err
	}
	available := map[string]bool{}
	for _, name := range list(index["names"]) {
		if meter, ok := name.(string); ok {
			available[meter] = true
		}
	}
	if len(available) == 0 {
		return nil, fmt.Errorf("/actuator/metrics lists no meters")
	}
	wanted := c.meters
	switch {
	case len(wanted) == 0:
		wanted = defaultMeters
	case len(wanted) == 1 && wanted[0] == "all":
		wanted = wanted[:0]
		for meter := range available {
			wanted = append(wanted, meter)
		}
		sort.Strings(wanted)
	}

	var samples []Sample
	for _, meter := range wanted {
		if !available[meter] {
			continue // not every version and configuration has every meter
		}
		document, err := c.client.GetJSON(ctx, "actuator", "/actuator/metrics/"+url.PathEscape(meter))
		if err != nil {
			return nil, err
		}
		tag := c.breakdown[meter]
		values := tagValues(document, tag)
		if tag == "" || len(values) == 0 {
			samples = append(samples, meterSamples(c.prefix, document, nil)...)
			continue
		}
		for _, value := range values {
			path := "/actuator/metrics/" + url.PathEscape(meter) + "?tag=" + url.QueryEscape(tag+":"+value)
			tagged, err := c.client.GetJSON(ctx, "actuator", path)
			if err != nil {
				return nil, err
			}
			samples = append(samples, meterSamples(c.prefix, tagged, []string{tag, value})...)
		}
	}
	return samples, nil
}

// tagValues lists the values of one tag of a meter.
func tagValues(document map[string]any, tag string) []string {
	if tag == "" {
		return nil
	}
	var values []string
	for _, entry := range list(document["availableTags"]) {
		record, ok := entry.(map[string]any)
		if !ok || text(record, "tag") != tag {
			continue
		}
		for _, value := range list(record["values"]) {
			if name, ok := value.(string); ok {
				values = append(values, name)
			}
		}
	}
	sort.Strings(values)
	return values
}

// meterSamples converts one answer of /actuator/metrics/<name> to Prometheus samples.
//
// The statistics tell what kind of meter it is: VALUE alone is a gauge, COUNT alone a counter,
// COUNT with TOTAL_TIME (and usually MAX) a timer. Naming follows Micrometer's Prometheus
// registry: dots become underscores, the base unit is appended, counters end in _total, timers
// give _seconds_count, _seconds_sum and _seconds_max.
func meterSamples(prefix string, document map[string]any, labels []string) []Sample {
	name := text(document, "name")
	if name == "" {
		return nil
	}
	help := text(document, "description")
	if help == "" {
		help = "Micrometer meter " + name + " of midPoint."
	} else {
		help += " (Micrometer meter " + name + " of midPoint.)"
	}
	unit := text(document, "baseUnit")
	statistics := map[string]float64{}
	for _, entry := range list(document["measurements"]) {
		record, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		if value, ok := number(record, "value"); ok {
			statistics[text(record, "statistic")] = value
		}
	}
	base := prefix + sanitizeName(name)
	_, hasCount := statistics["COUNT"]
	_, hasTime := statistics["TOTAL_TIME"]

	var samples []Sample
	switch {
	case hasCount && hasTime:
		timed := withUnit(base, unit)
		samples = append(samples,
			counter(timed+"_count", help, statistics["COUNT"], labels...),
			counter(timed+"_sum", help, statistics["TOTAL_TIME"], labels...))
		if maximum, ok := statistics["MAX"]; ok {
			samples = append(samples, gauge(timed+"_max", help, maximum, labels...))
		}
	case hasCount && len(statistics) == 1:
		samples = append(samples, counter(withUnit(base, unit)+"_total", help, statistics["COUNT"], labels...))
	default:
		names := make([]string, 0, len(statistics))
		for statistic := range statistics {
			names = append(names, statistic)
		}
		sort.Strings(names)
		for _, statistic := range names {
			metric := withUnit(base, unit)
			if statistic != "VALUE" {
				metric += "_" + strings.ToLower(statistic)
			}
			samples = append(samples, gauge(metric, help, statistics[statistic], labels...))
		}
	}
	return samples
}

func sanitizeName(name string) string {
	return strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' {
			return r
		}
		return '_'
	}, name)
}

// withUnit appends the base unit unless the name already ends with it.
func withUnit(name, unit string) string {
	unit = sanitizeName(unit)
	if unit == "" || strings.HasSuffix(name, "_"+unit) {
		return name
	}
	return name + "_" + unit
}
