// midpoint-exporter reads the state of a midPoint instance over its REST API and actuator and
// hands it to Prometheus: by being scraped (pull), by remote write (push), or both.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// version is set at build time: -ldflags "-X main.version=1.2.3".
var version = "dev"

// Config is everything the exporter can be told. Every flag has an environment variable of the
// same meaning; secrets are read from the environment or from a file, never from a flag, because
// command lines are visible to every user of the machine.
type Config struct {
	MidpointURL      string
	MidpointUsername string
	MidpointPassword string
	MidpointTimeout  time.Duration
	MidpointTLS      TLSOptions
	AuthBackoff      time.Duration

	Interval          time.Duration
	InventoryInterval time.Duration
	Collectors        []string
	ActuatorMeters    []string
	ActuatorPrefix    string
	TasksLimit        int
	InventoryTypes    []string
	ShadowKinds       []string

	ListenAddress string
	SelfMetrics   bool

	RemoteWrite        RemoteWriteConfig
	RemoteWriteTimeout time.Duration
	RemoteWriteTLS     TLSOptions

	LogFormat string
}

var allCollectors = []string{"probe", "actuator", "nodes", "resources", "tasks", "inventory"}

func env(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok && value != "" {
		return value
	}
	return fallback
}

func envDuration(name string, fallback time.Duration) time.Duration {
	if parsed, err := time.ParseDuration(env(name, "")); err == nil {
		return parsed
	}
	return fallback
}

func envBool(name string) bool {
	value, _ := strconv.ParseBool(env(name, "false"))
	return value
}

func envInt(name string, fallback int) int {
	if parsed, err := strconv.Atoi(env(name, "")); err == nil {
		return parsed
	}
	return fallback
}

// secret returns the value of the environment variable name, or the content of the file that
// the variable name_FILE (or the flag) points to.
func secret(name, file string) (string, error) {
	if file == "" {
		file = os.Getenv(name + "_FILE")
	}
	if file != "" {
		content, err := os.ReadFile(file)
		if err != nil {
			return "", fmt.Errorf("%s: %w", name, err)
		}
		return strings.TrimRight(string(content), "\r\n"), nil
	}
	return os.Getenv(name), nil
}

// labelList parses "name=value,name=value".
func labelList(value string) ([]Label, error) {
	var labels []Label
	for _, part := range splitList(value) {
		name, content, found := strings.Cut(part, "=")
		if !found || name == "" {
			return nil, fmt.Errorf("%q is not name=value", part)
		}
		labels = append(labels, Label{strings.TrimSpace(name), strings.TrimSpace(content)})
	}
	return labels, nil
}

func parseConfig(arguments []string) (*Config, error) {
	flags := flag.NewFlagSet("midpoint-exporter", flag.ContinueOnError)
	config := &Config{}
	var (
		collectorList, meters, types, kinds           string
		passwordFile, pushPasswordFile, pushTokenFile string
		pushHeaders, pushLabels                       string
		showVersion                                   bool
	)
	flags.StringVar(&config.MidpointURL, "midpoint.url", env("MIDPOINT_URL", "http://localhost:8080/midpoint"), "Base URL of midPoint, with the context path. [MIDPOINT_URL]")
	flags.StringVar(&config.MidpointUsername, "midpoint.username", env("MIDPOINT_USERNAME", ""), "User the exporter reads midPoint as. The password comes from MIDPOINT_PASSWORD or a file. [MIDPOINT_USERNAME]")
	flags.StringVar(&passwordFile, "midpoint.password-file", "", "File with the password of that user. [MIDPOINT_PASSWORD_FILE]")
	flags.DurationVar(&config.MidpointTimeout, "midpoint.timeout", envDuration("MIDPOINT_TIMEOUT", 15*time.Second), "Timeout of one request to midPoint. [MIDPOINT_TIMEOUT]")
	flags.StringVar(&config.MidpointTLS.CAFile, "midpoint.ca-file", env("MIDPOINT_CA_FILE", ""), "CA certificates to trust for midPoint, PEM. [MIDPOINT_CA_FILE]")
	flags.BoolVar(&config.MidpointTLS.InsecureSkipVerify, "midpoint.insecure-skip-verify", envBool("MIDPOINT_INSECURE_SKIP_VERIFY"), "Do not verify the certificate of midPoint. [MIDPOINT_INSECURE_SKIP_VERIFY]")
	flags.DurationVar(&config.AuthBackoff, "midpoint.auth-backoff", envDuration("MIDPOINT_AUTH_BACKOFF", 15*time.Minute), "After midPoint refuses the credentials, wait this long before the next authenticated request; polling on would keep the account locked. [MIDPOINT_AUTH_BACKOFF]")

	flags.DurationVar(&config.Interval, "interval", envDuration("INTERVAL", time.Minute), "How often midPoint is read, and how often metrics are pushed. [INTERVAL]")
	flags.DurationVar(&config.InventoryInterval, "inventory.interval", envDuration("INVENTORY_INTERVAL", 5*time.Minute), "How often the inventory collector counts objects; its searches are the most expensive part. [INVENTORY_INTERVAL]")
	flags.StringVar(&collectorList, "collectors", env("COLLECTORS", strings.Join(allCollectors, ",")), "Collectors to run. [COLLECTORS]")
	flags.StringVar(&meters, "actuator.meters", env("ACTUATOR_METERS", ""), "Micrometer meters to read: empty for the built-in selection, all, or a list of names. One request per meter and round. [ACTUATOR_METERS]")
	flags.StringVar(&config.ActuatorPrefix, "actuator.prefix", env("ACTUATOR_PREFIX", "midpoint_"), "Prefix of the metrics made from Micrometer meters. [ACTUATOR_PREFIX]")
	flags.IntVar(&config.TasksLimit, "tasks.limit", envInt("TASKS_LIMIT", 200), "Most open root tasks to export one by one. [TASKS_LIMIT]")
	flags.StringVar(&types, "inventory.types", env("INVENTORY_TYPES", "users,roles,orgs,services,archetypes,resources,cases,accessCertificationCampaigns"), "Object types to count, by REST name. [INVENTORY_TYPES]")
	flags.StringVar(&kinds, "inventory.shadow-kinds", env("INVENTORY_SHADOW_KINDS", "account,entitlement,generic"), "Shadow kinds to count, for the resources that have an object type of that kind. [INVENTORY_SHADOW_KINDS]")

	flags.StringVar(&config.ListenAddress, "web.listen-address", env("LISTEN_ADDRESS", ":9740"), "Address of /metrics. Empty disables the listener (push only). [LISTEN_ADDRESS]")
	flags.BoolVar(&config.SelfMetrics, "web.self-metrics", envBool("SELF_METRICS"), "Also export the Go runtime and process metrics of the exporter itself. [SELF_METRICS]")

	flags.StringVar(&config.RemoteWrite.URL, "remote-write.url", env("REMOTE_WRITE_URL", ""), "Prometheus remote write endpoint to push to, for example https://prometheus.example.com/api/v1/write. Empty disables pushing. [REMOTE_WRITE_URL]")
	flags.StringVar(&config.RemoteWrite.Username, "remote-write.username", env("REMOTE_WRITE_USERNAME", ""), "User for HTTP Basic authentication at the receiver. Password from REMOTE_WRITE_PASSWORD or a file. [REMOTE_WRITE_USERNAME]")
	flags.StringVar(&pushPasswordFile, "remote-write.password-file", "", "File with that password. [REMOTE_WRITE_PASSWORD_FILE]")
	flags.StringVar(&pushTokenFile, "remote-write.bearer-token-file", "", "File with a bearer token for the receiver; the token itself can be in REMOTE_WRITE_BEARER_TOKEN. [REMOTE_WRITE_BEARER_TOKEN_FILE]")
	flags.StringVar(&pushHeaders, "remote-write.headers", env("REMOTE_WRITE_HEADERS", ""), "Extra request headers, name=value,name=value; for example X-Scope-OrgID=team for Mimir. [REMOTE_WRITE_HEADERS]")
	flags.StringVar(&pushLabels, "remote-write.labels", env("REMOTE_WRITE_LABELS", ""), "Labels added to every pushed series, name=value,name=value. job and instance are added when missing. [REMOTE_WRITE_LABELS]")
	flags.IntVar(&config.RemoteWrite.QueueSize, "remote-write.queue-size", envInt("REMOTE_WRITE_QUEUE_SIZE", 120), "Rounds kept while the receiver is unreachable; older ones are dropped. [REMOTE_WRITE_QUEUE_SIZE]")
	flags.DurationVar(&config.RemoteWriteTimeout, "remote-write.timeout", envDuration("REMOTE_WRITE_TIMEOUT", 30*time.Second), "Timeout of one remote write request. [REMOTE_WRITE_TIMEOUT]")
	flags.StringVar(&config.RemoteWriteTLS.CAFile, "remote-write.ca-file", env("REMOTE_WRITE_CA_FILE", ""), "CA certificates to trust for the receiver, PEM. [REMOTE_WRITE_CA_FILE]")
	flags.BoolVar(&config.RemoteWriteTLS.InsecureSkipVerify, "remote-write.insecure-skip-verify", envBool("REMOTE_WRITE_INSECURE_SKIP_VERIFY"), "Do not verify the certificate of the receiver. [REMOTE_WRITE_INSECURE_SKIP_VERIFY]")

	flags.StringVar(&config.LogFormat, "log.format", env("LOG_FORMAT", "text"), "Log format: text or json. [LOG_FORMAT]")
	flags.BoolVar(&showVersion, "version", false, "Print the version and exit.")
	if err := flags.Parse(arguments); err != nil {
		return nil, err
	}
	if showVersion {
		fmt.Println("midpoint-exporter", version)
		return nil, flag.ErrHelp
	}

	var err error
	if config.MidpointPassword, err = secret("MIDPOINT_PASSWORD", passwordFile); err != nil {
		return nil, err
	}
	if config.RemoteWrite.Password, err = secret("REMOTE_WRITE_PASSWORD", pushPasswordFile); err != nil {
		return nil, err
	}
	if config.RemoteWrite.BearerToken, err = secret("REMOTE_WRITE_BEARER_TOKEN", pushTokenFile); err != nil {
		return nil, err
	}
	if config.RemoteWrite.Headers, err = labelList(pushHeaders); err != nil {
		return nil, fmt.Errorf("remote-write.headers: %w", err)
	}
	if config.RemoteWrite.Labels, err = labelList(pushLabels); err != nil {
		return nil, fmt.Errorf("remote-write.labels: %w", err)
	}

	target, err := url.Parse(config.MidpointURL)
	if err != nil || target.Host == "" || (target.Scheme != "http" && target.Scheme != "https") {
		return nil, fmt.Errorf("midpoint.url %q is not an http(s) URL", config.MidpointURL)
	}
	if config.MidpointUsername == "" || config.MidpointPassword == "" {
		return nil, errors.New("the user and the password for midPoint are required: MIDPOINT_USERNAME and MIDPOINT_PASSWORD (or MIDPOINT_PASSWORD_FILE)")
	}
	if config.Interval < 5*time.Second {
		return nil, errors.New("interval must be at least 5s")
	}
	if config.InventoryInterval < config.Interval {
		config.InventoryInterval = config.Interval
	}
	if config.ListenAddress == "" && config.RemoteWrite.URL == "" {
		return nil, errors.New("nothing to do: set web.listen-address (pull), remote-write.url (push) or both")
	}
	if config.RemoteWrite.URL != "" {
		receiver, err := url.Parse(config.RemoteWrite.URL)
		if err != nil || receiver.Host == "" || (receiver.Scheme != "http" && receiver.Scheme != "https") {
			return nil, fmt.Errorf("remote-write.url %q is not an http(s) URL", config.RemoteWrite.URL)
		}
		// A pushed series has nobody to give it job and instance, so the exporter does.
		config.RemoteWrite.Labels = withDefault(config.RemoteWrite.Labels, "job", "midpoint")
		config.RemoteWrite.Labels = withDefault(config.RemoteWrite.Labels, "instance", target.Host)
	}

	config.Collectors = splitList(collectorList)
	for _, name := range config.Collectors {
		if !contains(allCollectors, name) {
			return nil, fmt.Errorf("unknown collector %q; there are: %s", name, strings.Join(allCollectors, ", "))
		}
	}
	config.ActuatorMeters = splitList(meters)
	config.InventoryTypes = splitList(types)
	config.ShadowKinds = splitList(kinds)
	return config, nil
}

func withDefault(labels []Label, name, value string) []Label {
	for _, label := range labels {
		if label.Name == name {
			return labels
		}
	}
	return append(labels, Label{name, value})
}

func contains(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

// App is the exporter, wired together.
type App struct {
	config   *Config
	registry *prometheus.Registry
	runner   *Runner
	client   *Client
	writer   *RemoteWriter
	logger   *slog.Logger
}

func newApp(config *Config, logger *slog.Logger) (*App, error) {
	midpointHTTP, err := newHTTPClient(config.MidpointTimeout, config.MidpointTLS)
	if err != nil {
		return nil, err
	}
	client := NewClient(config.MidpointURL, config.MidpointUsername, config.MidpointPassword, midpointHTTP, config.AuthBackoff)
	registry := prometheus.NewRegistry()
	store := NewStore()
	registry.MustRegister(store)
	metrics := newSelfMetrics(registry, client)
	if config.SelfMetrics {
		registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	}

	runner := NewRunner(store, metrics, logger)
	available := map[string]struct {
		collector Collector
		every     time.Duration
	}{
		"probe":     {probeCollector{client}, config.Interval},
		"actuator":  {actuatorCollector{client: client, prefix: config.ActuatorPrefix, meters: config.ActuatorMeters, breakdown: defaultBreakdown}, config.Interval},
		"nodes":     {nodeCollector{client}, config.Interval},
		"resources": {resourceCollector{client}, config.Interval},
		"tasks":     {taskCollector{client: client, limit: config.TasksLimit}, config.Interval},
		"inventory": {newInventoryCollector(client, config.InventoryTypes, config.ShadowKinds), config.InventoryInterval},
	}
	for _, name := range allCollectors { // fixed order: the probe goes first and finds a bad password with one request
		if contains(config.Collectors, name) {
			runner.Add(available[name].collector, available[name].every)
		}
	}

	app := &App{config: config, registry: registry, runner: runner, client: client, logger: logger}
	if config.RemoteWrite.URL != "" {
		pushHTTP, err := newHTTPClient(config.RemoteWriteTimeout, config.RemoteWriteTLS)
		if err != nil {
			return nil, err
		}
		metrics.registerPush(registry)
		app.writer = NewRemoteWriter(config.RemoteWrite, registry, pushHTTP, metrics, logger)
	}
	return app, nil
}

// round reads midPoint once and queues the result for pushing.
func (a *App) round(ctx context.Context) {
	a.client.BeginRound()
	a.runner.RunDue(ctx)
	if ctx.Err() != nil {
		return // interrupted by shutdown: half a round is not worth pushing
	}
	if a.writer != nil {
		a.writer.Snapshot(time.Now())
	}
}

func (a *App) handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(a.registry, promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError}))
	mux.HandleFunc("/healthz", func(writer http.ResponseWriter, _ *http.Request) { fmt.Fprintln(writer, "ok") })
	mux.HandleFunc("/", func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/" {
			http.NotFound(writer, request)
			return
		}
		fmt.Fprintf(writer, "<html><head><title>midPoint exporter</title></head><body><h1>midPoint exporter %s</h1><p><a href=\"/metrics\">Metrics</a></p></body></html>\n", version)
	})
	return mux
}

func (a *App) run(ctx context.Context) error {
	failed := make(chan error, 1)
	var server *http.Server
	if a.config.ListenAddress != "" {
		listener, err := net.Listen("tcp", a.config.ListenAddress)
		if err != nil {
			return err
		}
		server = &http.Server{Handler: a.handler(), ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
				failed <- err
			}
		}()
		a.logger.Info("serving metrics", "address", listener.Addr().String())
	}
	if a.writer != nil {
		go a.writer.Run(ctx)
		a.logger.Info("pushing metrics", "interval", a.config.Interval.String(), "receiver", redact(a.config.RemoteWrite.URL))
	}

	ticker := time.NewTicker(a.config.Interval)
	defer ticker.Stop()
	a.round(ctx)
	for {
		select {
		case <-ticker.C:
			a.round(ctx)
		case err := <-failed:
			return err
		case <-ctx.Done():
			shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if a.writer != nil {
				a.writer.Flush(shutdown)
			}
			if server != nil {
				_ = server.Shutdown(shutdown)
			}
			return nil
		}
	}
}

// redact removes credentials that somebody may have put into a URL.
func redact(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		return "(unparseable URL)"
	}
	parsed.User = nil
	parsed.RawQuery = ""
	return parsed.String()
}

func main() {
	config, err := parseConfig(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "midpoint-exporter:", err)
		os.Exit(2)
	}
	var handler slog.Handler = slog.NewTextHandler(os.Stderr, nil)
	if config.LogFormat == "json" {
		handler = slog.NewJSONHandler(os.Stderr, nil)
	}
	logger := slog.New(handler)

	app, err := newApp(config, logger)
	if err != nil {
		logger.Error("starting", "error", err.Error())
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	logger.Info("midpoint-exporter starting", "version", version, "midpoint", redact(config.MidpointURL),
		"user", config.MidpointUsername, "collectors", strings.Join(config.Collectors, ","), "interval", config.Interval.String())
	if err := app.run(ctx); err != nil {
		logger.Error("stopped", "error", err.Error())
		os.Exit(1)
	}
}
