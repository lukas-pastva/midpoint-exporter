package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ErrAuthPaused is returned while the exporter holds back authenticated requests after midPoint
// refused its credentials. See Client.pauseAuth.
var ErrAuthPaused = errors.New("authenticated requests are paused after an authentication failure")

// ErrUnreachable is returned when midPoint gave no answer at all, and for the rest of that round.
var ErrUnreachable = errors.New("midPoint did not answer")

// Client talks to one midPoint instance: REST API and actuator, HTTP Basic authentication.
type Client struct {
	base     string
	username string
	password string
	http     *http.Client
	backoff  time.Duration
	now      func() time.Time

	mu          sync.Mutex
	pausedUntil time.Time
	unreachable error // set when a request of the current round got no answer

	// onRequest is called once for every request sent, with the collector that asked for it and
	// the HTTP status ("error" when there was no answer).
	onRequest func(collector, code string)
	// onAuthFailure is called when midPoint answers 401.
	onAuthFailure func()
}

// TLSOptions are the settings shared by the two HTTP clients of the exporter.
type TLSOptions struct {
	CAFile             string
	InsecureSkipVerify bool
}

func newHTTPClient(timeout time.Duration, options TLSOptions) (*http.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: options.InsecureSkipVerify} //nolint:gosec // opt-in
	if options.CAFile != "" {
		pem, err := os.ReadFile(options.CAFile)
		if err != nil {
			return nil, fmt.Errorf("reading CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("no certificate found in %s", options.CAFile)
		}
		transport.TLSClientConfig.RootCAs = pool
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		// A redirect from midPoint means a login page (single sign-on proxy, wrong address); following
		// it would only turn a clear failure into an HTML page with status 200.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

// NewClient returns a client for the midPoint at base, for example http://midpoint:8080/midpoint.
func NewClient(base, username, password string, httpClient *http.Client, backoff time.Duration) *Client {
	return &Client{
		base:          strings.TrimRight(base, "/"),
		username:      username,
		password:      password,
		http:          httpClient,
		backoff:       backoff,
		now:           time.Now,
		onRequest:     func(string, string) {},
		onAuthFailure: func() {},
	}
}

// Response is what the collectors need from an answer of midPoint.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
}

// OK tells whether midPoint carried the operation out. 240 (handled error) and 250 (partial
// error) are midPoint's own status codes for "done, with a warning inside the result".
func (r *Response) OK() bool {
	return r.Status == http.StatusOK || r.Status == 240 || r.Status == 250
}

// JSON decodes the body into a generic document.
func (r *Response) JSON() (map[string]any, error) {
	var document map[string]any
	decoder := json.NewDecoder(bytes.NewReader(r.Body))
	decoder.UseNumber()
	if err := decoder.Decode(&document); err != nil {
		return nil, fmt.Errorf("answer is not a JSON object: %w", err)
	}
	return document, nil
}

// AuthPaused tells whether authenticated requests are being held back, and until when.
func (c *Client) AuthPaused() (bool, time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now().Before(c.pausedUntil), c.pausedUntil
}

// pauseAuth stops authenticated requests for the backoff period.
//
// midPoint locks a user after a few failed logins (with the default security policy of 4.11: three
// within three minutes, locked for fifteen), and every further attempt keeps the user locked. An exporter that keeps polling with a
// wrong or expired password therefore locks its own account for good. After a 401 the exporter
// sends nothing that needs the credentials until the backoff has passed, then tries once.
func (c *Client) pauseAuth() {
	c.mu.Lock()
	c.pausedUntil = c.now().Add(c.backoff)
	c.mu.Unlock()
	c.onAuthFailure()
}

// BeginRound starts a new round of collection: midPoint gets a new chance to answer.
//
// Within a round the first request without an answer ends all the others: a midPoint that is down
// would otherwise cost one timeout per request, dozens of them, and the round would never finish
// before the next one is due.
func (c *Client) BeginRound() {
	c.mu.Lock()
	c.unreachable = nil
	c.mu.Unlock()
}

// Do sends one request. path is relative to the base URL and may contain a query string.
// With authenticated=false no credentials are sent (the health endpoint needs none).
func (c *Client) Do(ctx context.Context, collector, method, path string, body any, authenticated bool) (*Response, error) {
	if authenticated {
		if paused, until := c.AuthPaused(); paused {
			return nil, fmt.Errorf("%w (until %s)", ErrAuthPaused, until.UTC().Format(time.RFC3339))
		}
	}
	c.mu.Lock()
	unreachable := c.unreachable
	c.mu.Unlock()
	if unreachable != nil {
		return nil, unreachable
	}
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.base+path, reader)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", "midpoint-exporter/"+version)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if authenticated {
		request.SetBasicAuth(c.username, c.password)
	}
	answer, err := c.http.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err() // cancelled by the exporter, not a failure of midPoint
		}
		c.onRequest(collector, "error")
		failure := fmt.Errorf("%w: %v", ErrUnreachable, sanitize(err))
		c.mu.Lock()
		c.unreachable = failure
		c.mu.Unlock()
		return nil, failure
	}
	defer answer.Body.Close()
	c.onRequest(collector, strconv.Itoa(answer.StatusCode))
	content, err := io.ReadAll(io.LimitReader(answer.Body, 64<<20))
	if err != nil {
		return nil, fmt.Errorf("reading the answer of %s: %w", path, err)
	}
	if authenticated && answer.StatusCode == http.StatusUnauthorized {
		c.pauseAuth()
		return nil, fmt.Errorf("midPoint refused the credentials (401 at %s); authenticated requests paused for %s", path, c.backoff)
	}
	return &Response{Status: answer.StatusCode, Header: answer.Header, Body: content}, nil
}

// sanitize removes the URL from a transport error: it never contains the password (that travels in
// a header), but keeping messages short makes the log readable.
func sanitize(err error) error {
	var urlError *url.Error
	if errors.As(err, &urlError) {
		return fmt.Errorf("%s: %w", urlError.Op, urlError.Err)
	}
	return err
}

// GetJSON reads a JSON document and fails unless midPoint answered 200, 240 or 250.
func (c *Client) GetJSON(ctx context.Context, collector, path string) (map[string]any, error) {
	answer, err := c.Do(ctx, collector, http.MethodGet, path, nil, true)
	if err != nil {
		return nil, err
	}
	if !answer.OK() {
		return nil, statusError(path, answer)
	}
	return answer.JSON()
}

// Search runs POST <type>/search with a filter in midPoint Query Language and returns the objects.
func (c *Client) Search(ctx context.Context, collector, restType, filter string, maxSize int, options string) ([]map[string]any, error) {
	answer, err := c.search(ctx, collector, restType, filter, maxSize, options, false)
	if err != nil {
		return nil, err
	}
	document, err := answer.JSON()
	if err != nil {
		return nil, err
	}
	return objectList(document)
}

// Count returns the number of objects that match the filter. It asks for one object and reads the
// total from the header X-Total-Count, so the cost does not grow with the number of objects.
func (c *Client) Count(ctx context.Context, collector, restType, filter, options string) (float64, error) {
	answer, err := c.search(ctx, collector, restType, filter, 1, options, true)
	if err != nil {
		return 0, err
	}
	header := answer.Header.Get("X-Total-Count")
	total, err := strconv.ParseFloat(header, 64)
	if err != nil {
		return 0, fmt.Errorf("search of %s: header X-Total-Count is %q", restType, header)
	}
	return total, nil
}

func (c *Client) search(ctx context.Context, collector, restType, filter string, maxSize int, options string, count bool) (*Response, error) {
	query := map[string]any{"paging": map[string]any{"maxSize": maxSize}}
	if filter != "" {
		query["filter"] = map[string]any{"text": filter}
	}
	parameters := url.Values{}
	if count {
		parameters.Set("returnTotalCount", "true")
	}
	for _, option := range strings.Split(options, ",") {
		if option != "" {
			parameters.Add("options", option)
		}
	}
	path := "/ws/rest/" + restType + "/search"
	if len(parameters) > 0 {
		path += "?" + parameters.Encode()
	}
	answer, err := c.Do(ctx, collector, http.MethodPost, path, map[string]any{"query": query}, true)
	if err != nil {
		return nil, err
	}
	if !answer.OK() {
		return nil, statusError(path, answer)
	}
	return answer, nil
}

// StatusError is an answer with an unexpected status. Body is what midPoint sent, for the callers
// that need to tell one failure from another.
type StatusError struct {
	Path    string
	Status  int
	Message string
	Body    string
}

func (e *StatusError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("%s answered %d: %s", e.Path, e.Status, e.Message)
	}
	return fmt.Sprintf("%s answered %d", e.Path, e.Status)
}

// statusError describes an answer with an unexpected status, with midPoint's own message when
// the body carries one.
func statusError(path string, answer *Response) error {
	message := ""
	if document, err := answer.JSON(); err == nil {
		message = text(document, "object", "message")
		if message == "" {
			message = text(document, "message")
		}
	}
	if answer.Status >= 300 && answer.Status < 400 {
		message = "redirected to " + answer.Header.Get("Location") + " (a login page in front of midPoint?)"
	}
	return &StatusError{Path: path, Status: answer.Status, Message: message, Body: string(answer.Body)}
}

// objectList unwraps the list midPoint returns from a search or a collection GET:
// {"object": {"object": [ ... ]}}. The inner key is missing when nothing matches, and it holds a
// single object instead of an array when there is exactly one.
func objectList(document map[string]any) ([]map[string]any, error) {
	wrapper, ok := document["object"].(map[string]any)
	if !ok {
		return nil, errors.New("answer is not a list of objects")
	}
	if kind, _ := wrapper["@type"].(string); strings.Contains(kind, "OperationResultType") {
		return nil, fmt.Errorf("midPoint answered with an operation result instead of a list: %s", text(wrapper, "message"))
	}
	var objects []map[string]any
	for _, item := range list(wrapper["object"]) {
		if object, ok := item.(map[string]any); ok {
			objects = append(objects, object)
		}
	}
	return objects, nil
}

// ----------------------------------------------------------------------------------------------
// Helpers for midPoint's JSON, where a multi-valued item with one value is not an array, a name
// is either a string or {"orig": ..., "norm": ...}, and reference attributes may carry a prefix.
// ----------------------------------------------------------------------------------------------

// list returns the values of an item that may be missing, single or an array.
func list(value any) []any {
	switch typed := value.(type) {
	case nil:
		return nil
	case []any:
		return typed
	default:
		return []any{typed}
	}
}

// lookup walks nested objects.
func lookup(document map[string]any, path ...string) any {
	var current any = document
	for _, key := range path {
		object, ok := current.(map[string]any)
		if !ok {
			return nil
		}
		current = object[key]
	}
	return current
}

// text returns the string at path; for a PolyString its original form.
func text(document map[string]any, path ...string) string {
	switch typed := lookup(document, path...).(type) {
	case string:
		return typed
	case map[string]any:
		if original, ok := typed["orig"].(string); ok {
			return original
		}
	case json.Number:
		return typed.String()
	case bool:
		return strconv.FormatBool(typed)
	}
	return ""
}

// number returns the numeric value at path.
func number(document map[string]any, path ...string) (float64, bool) {
	switch typed := lookup(document, path...).(type) {
	case json.Number:
		value, err := typed.Float64()
		return value, err == nil
	case float64:
		return typed, true
	case string:
		value, err := strconv.ParseFloat(typed, 64)
		return value, err == nil
	}
	return 0, false
}

// timestamp parses an xsd:dateTime at path and returns it in seconds since the epoch.
func timestamp(document map[string]any, path ...string) (float64, bool) {
	raw := text(document, path...)
	if raw == "" {
		return 0, false
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999999"} {
		if parsed, err := time.Parse(layout, raw); err == nil {
			return float64(parsed.UnixMilli()) / 1000, true
		}
	}
	return 0, false
}

func boolFloat(value bool) float64 {
	if value {
		return 1
	}
	return 0
}
