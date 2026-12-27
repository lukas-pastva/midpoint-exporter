package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protowire"
)

// fakeMidpoint answers like midPoint 4.11 does, for the requests the exporter sends. The shapes
// are copied from a real instance: single values that are not arrays, PolyString names, the
// header X-Total-Count, status 250 for the resource list.
type fakeMidpoint struct {
	mu            sync.Mutex
	password      string
	authenticated int // requests that carried credentials
	paths         []string
	searches      []string       // "type|filter" of every search
	counts        map[string]int // "type|filter" -> X-Total-Count
	denyCampaigns bool
}

// The kinds the resources of the stand-in have an object type for. r3 does not show its schema
// handling, as for a user who may read only a few items of a resource.
var fakeKinds = map[string]string{"r1": "account entitlement generic", "r2": "account", "r3": "account"}

const (
	testUser     = "exporter"
	testPassword = "correct-password"
)

func (f *fakeMidpoint) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		path := strings.TrimPrefix(r.URL.Path, "/midpoint")
		f.paths = append(f.paths, r.Method+" "+path)
		reply := func(status int, body string) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		}
		if path == "/actuator/health" {
			reply(200, `{"status":"UP"}`)
			return
		}
		user, password, ok := r.BasicAuth()
		if ok {
			f.authenticated++
		}
		if !ok || user != testUser || password != f.password {
			reply(401, `{"error":"Unauthorized"}`)
			return
		}
		switch {
		case path == "/actuator/info":
			reply(200, `{"name":"Midpoint","version":"4.11.2","build":"v4.11.2","branch":"support-4.11"}`)
		case path == "/actuator/metrics":
			reply(200, `{"names":["jvm.memory.used","tomcat.global.request","tomcat.global.error","process.cpu.usage","jvm.gc.pause","tomcat.threads.busy","jvm.gc.overhead","not.in.the.default.list"]}`)
		case strings.HasPrefix(path, "/actuator/metrics/"):
			reply(200, f.meter(strings.TrimPrefix(path, "/actuator/metrics/"), r.URL.Query().Get("tag")))
		case path == "/ws/rest/self":
			reply(200, `{"user":{"oid":"1","name":"exporter"}}`)
		case path == "/ws/rest/nodes":
			reply(200, `{"@ns":"x","object":{"@type":"c:ObjectListType","object":{"@type":"c:NodeType","oid":"n1","name":"DefaultNode","hostname":"midpoint-0","lastCheckInTime":"2026-12-27T14:42:05.664Z","operationalState":"up","clustered":false,"executionState":"running","errorState":"ok","build":{"version":"4.11.2"}}}}`)
		case path == "/ws/rest/resources":
			if r.URL.Query().Get("options") != "noFetch" {
				reply(500, `{"object":{"@type":"c:OperationResultType","message":"the exporter must not make midPoint contact the resources"}}`)
				return
			}
			// 250: midPoint 4.11 answers the resource list with "partial error" for a restricted user
			reply(250, `{"object":{"@type":"c:ObjectListType","object":[
				{"oid":"r1","name":{"orig":"OpenLDAP","norm":"openldap"},"operationalState":{"lastAvailabilityStatus":"up","timestamp":"2026-12-23T10:51:41.285Z"},
				 "schemaHandling":{"objectType":[{"@id":1,"kind":"account","intent":"default"},{"@id":2,"kind":"entitlement","intent":"group"},{"@id":3,"kind":"generic","intent":"ou"}]}},
				{"oid":"r2","name":"HR feed","operationalState":{"lastAvailabilityStatus":"down","timestamp":"2026-12-26T08:00:00Z"},"administrativeOperationalState":{"administrativeAvailabilityStatus":"maintenance"},
				 "schemaHandling":{"objectType":{"@id":1,"intent":"default"}}},
				{"oid":"r3","name":"Never used"},
				{"oid":"r4","name":"LDAP template","template":true}]}}`)
		case strings.HasSuffix(path, "/search") && r.Method == http.MethodPost:
			f.search(w, r, strings.TrimSuffix(strings.TrimPrefix(path, "/ws/rest/"), "/search"), reply)
		default:
			reply(404, `{"object":{"@type":"c:OperationResultType","message":"no such operation"}}`)
		}
	})
}

func (f *fakeMidpoint) meter(name, tag string) string {
	switch name {
	case "jvm.memory.used":
		value := map[string]string{"": "3.0E8", "area:heap": "2.0E8", "area:nonheap": "1.0E8"}[tag]
		return `{"name":"jvm.memory.used","description":"The amount of used memory","baseUnit":"bytes","measurements":[{"statistic":"VALUE","value":` + value + `}],"availableTags":[{"tag":"area","values":["nonheap","heap"]},{"tag":"id","values":["G1 Old Gen"]}]}`
	case "tomcat.global.request":
		return `{"name":"tomcat.global.request","description":null,"baseUnit":"seconds","measurements":[{"statistic":"COUNT","value":72165.0},{"statistic":"TOTAL_TIME","value":879.17}],"availableTags":[{"tag":"name","values":["http-nio-8080"]}]}`
	case "tomcat.global.error":
		return `{"name":"tomcat.global.error","description":null,"baseUnit":null,"measurements":[{"statistic":"COUNT","value":12.0}],"availableTags":[]}`
	case "process.cpu.usage":
		return `{"name":"process.cpu.usage","description":"The recent cpu usage for the Java Virtual Machine process","baseUnit":null,"measurements":[{"statistic":"VALUE","value":0.25}],"availableTags":[]}`
	case "jvm.gc.pause":
		return `{"name":"jvm.gc.pause","description":"Time spent in GC pause","baseUnit":"seconds","measurements":[{"statistic":"COUNT","value":40.0},{"statistic":"TOTAL_TIME","value":1.5},{"statistic":"MAX","value":0.2}],"availableTags":[]}`
	case "tomcat.threads.busy":
		return `{"name":"tomcat.threads.busy","description":null,"baseUnit":"threads","measurements":[{"statistic":"VALUE","value":3.0}],"availableTags":[]}`
	case "jvm.gc.overhead":
		return `{"name":"jvm.gc.overhead","description":"GC overhead","baseUnit":"percent","measurements":[{"statistic":"VALUE","value":0.01}],"availableTags":[]}`
	}
	return `{"name":"` + name + `","measurements":[{"statistic":"VALUE","value":1}],"availableTags":[]}`
}

func (f *fakeMidpoint) search(w http.ResponseWriter, r *http.Request, restType string, reply func(int, string)) {
	var body struct {
		Query struct {
			Filter struct{ Text string } `json:"filter"`
		} `json:"query"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	filter := body.Query.Filter.Text
	f.searches = append(f.searches, restType+"|"+filter)
	if restType == "shadows" && (!strings.Contains(filter, "resourceRef") || r.URL.Query().Get("options") != "noFetch") {
		reply(500, `{"object":{"@type":"c:OperationResultType","message":"Resource not defined in a search query: null"}}`)
		return
	}
	if restType == "shadows" {
		// what 4.11.2 answers for a kind the resource has no object type for
		for oid, kinds := range fakeKinds {
			for _, kind := range []string{"account", "entitlement", "generic"} {
				if strings.Contains(filter, `oid = "`+oid+`"`) && strings.Contains(filter, `kind = "`+kind+`"`) && !strings.Contains(kinds, kind) {
					reply(502, `{"@ns":"x","object":{"@type":"c:OperationResultType","operation":"searchObjects","status":"fatal_error","message":"Couldn't search objects in provisioning","partialResults":{"operation":"search","status":"fatal_error","message":"No object type definition for `+strings.ToUpper(kind)+`/null in resource:`+oid+`"}}}`)
					return
				}
			}
		}
	}
	if restType == "accessCertificationCampaigns" && f.denyCampaigns {
		reply(403, `{"object":{"@type":"c:OperationResultType","message":"Access denied"}}`)
		return
	}
	if r.URL.Query().Get("returnTotalCount") == "true" {
		w.Header().Set("X-Total-Count", fmt.Sprint(f.counts[restType+"|"+filter]))
		reply(200, `{"object":{"@type":"c:ObjectListType"}}`)
		return
	}
	switch restType {
	case "tasks":
		reply(200, `{"object":{"@type":"c:ObjectListType","object":[
			{"oid":"t1","name":"Reconciliation: LDAP","executionState":"runnable","schedulingState":"ready","resultStatus":"partial_error",
			 "lastRunStartTimestamp":"2026-12-27T14:00:00.000Z","lastRunFinishTimestamp":"2026-12-27T14:02:30.500Z","progress":120,
			 "schedule":{"interval":900},
			 "activityState":{"activity":{"realizationState":"complete","activity":[
				{"identifier":"resourceObjects","progress":{"committed":[{"outcome":{"outcome":"success"},"count":100},{"outcome":{"outcome":"failure"},"count":3}],"uncommitted":{"outcome":{"outcome":"success"},"count":17}}},
				{"identifier":"remainingShadows","progress":{"committed":{"outcome":{"outcome":"skip"},"count":2}}}]}}},
			{"oid":"t2","name":{"orig":"Recompute all users","norm":"recompute all users"},"executionState":"suspended","schedulingState":"suspended","schedule":{"recurrence":"single"}}]}}`)
	case "cases":
		reply(200, `{"object":{"@type":"c:ObjectListType","object":{"oid":"c1","name":"Assigning role","state":"open","workItem":[
			{"@id":1,"createTimestamp":"2026-12-20T10:00:00Z"},
			{"@id":2,"createTimestamp":"2026-12-25T10:00:00Z"},
			{"@id":3,"createTimestamp":"2026-12-01T10:00:00Z","closeTimestamp":"2026-12-02T10:00:00Z"}]}}}`)
	case "accessCertificationCampaigns":
		reply(200, `{"object":{"@type":"c:ObjectListType","object":[{"oid":"a1","name":"Q4","state":"inReviewStage"},{"oid":"a2","name":"Q3","state":"closed"}]}}`)
	default:
		reply(200, `{"object":{"@type":"c:ObjectListType"}}`)
	}
}

func newFake() *fakeMidpoint {
	return &fakeMidpoint{password: testPassword, counts: map[string]int{
		"users|": 250, "roles|": 40, "cases|": 7,
		`users|activation/effectiveStatus = "enabled"`:                                         240,
		`users|activation/effectiveStatus = "disabled"`:                                        10,
		`tasks|executionState = "runnable"`:                                                    5,
		`tasks|executionState = "suspended"`:                                                   1,
		`tasks|executionState = "closed"`:                                                      300,
		`cases|state = "open"`:                                                                 1,
		`shadows|resourceRef matches (oid = "r1") and kind = "account" and intent = "default"`: 200,
		`shadows|resourceRef matches (oid = "r1") and kind = "account" and intent = "default" and dead = true`:                            4,
		`shadows|resourceRef matches (oid = "r1") and kind = "account" and intent = "default" and synchronizationSituation = "linked"`:    190,
		`shadows|resourceRef matches (oid = "r1") and kind = "account" and intent = "default" and synchronizationSituation = "unmatched"`: 6,
		`shadows|resourceRef matches (oid = "r1") and kind = "entitlement" and intent = "group"`:                                          12,
	}}
}

func testApp(t *testing.T, fake *fakeMidpoint, extra ...string) (*App, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(fake.handler())
	t.Cleanup(server.Close)
	t.Setenv("MIDPOINT_PASSWORD", testPassword)
	arguments := append([]string{"-midpoint.url", server.URL + "/midpoint", "-midpoint.username", testUser,
		"-inventory.types", "users,roles"}, extra...)
	config, err := parseConfig(arguments)
	if err != nil {
		t.Fatal(err)
	}
	app, err := newApp(config, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return app, server
}

// gathered returns every series of the registry as "name{label="value",...}" -> value.
func gathered(t *testing.T, app *App) map[string]float64 {
	t.Helper()
	families, err := app.registry.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	result := map[string]float64{}
	for _, one := range seriesFromFamilies(families, nil) {
		result[seriesName(one.labels)] = one.value
	}
	return result
}

func seriesName(labels []Label) string {
	name := ""
	var rest []string
	for _, label := range labels {
		if label.Name == "__name__" {
			name = label.Value
		} else {
			rest = append(rest, fmt.Sprintf("%s=%q", label.Name, label.Value))
		}
	}
	if len(rest) == 0 {
		return name
	}
	return name + "{" + strings.Join(rest, ",") + "}"
}

func expect(t *testing.T, got map[string]float64, want map[string]float64) {
	t.Helper()
	for name, value := range want {
		actual, ok := got[name]
		if !ok {
			t.Errorf("missing series %s", name)
			continue
		}
		if math.Abs(actual-value) > 1e-6 {
			t.Errorf("%s = %v, want %v", name, actual, value)
		}
	}
	if t.Failed() {
		names := make([]string, 0, len(got))
		for name := range got {
			names = append(names, name)
		}
		sort.Strings(names)
		t.Logf("series present:\n%s", strings.Join(names, "\n"))
	}
}

func TestRoundReadsEverything(t *testing.T) {
	fake := newFake()
	app, _ := testApp(t, fake)
	app.round(context.Background())
	got := gathered(t, app)
	expect(t, got, map[string]float64{
		`midpoint_up`:                            1,
		`midpoint_probe_success{probe="health"}`: 1,
		`midpoint_probe_success{probe="rest"}`:   1,
		`midpoint_build_info{branch="support-4.11",build="v4.11.2",version="4.11.2"}`: 1,
		// actuator: names as Micrometer's Prometheus registry would give them, plus the prefix
		`midpoint_jvm_memory_used_bytes{area="heap"}`:    2.0e8,
		`midpoint_jvm_memory_used_bytes{area="nonheap"}`: 1.0e8,
		`midpoint_tomcat_global_request_seconds_count`:   72165,
		`midpoint_tomcat_global_request_seconds_sum`:     879.17,
		`midpoint_tomcat_global_error_total`:             12,
		`midpoint_process_cpu_usage`:                     0.25,
		`midpoint_jvm_gc_pause_seconds_count`:            40,
		`midpoint_jvm_gc_pause_seconds_max`:              0.2,
		`midpoint_tomcat_threads_busy_threads`:           3,
		`midpoint_jvm_gc_overhead_percent`:               0.01,
		// nodes
		`midpoint_node_up{node="DefaultNode"}`:                              1,
		`midpoint_node_scheduler_running{node="DefaultNode"}`:               1,
		`midpoint_node_error{node="DefaultNode"}`:                           0,
		`midpoint_node_last_check_in_timestamp_seconds{node="DefaultNode"}`: 1798382525.664,
		// resources: a PolyString name, a down one in maintenance, one never contacted, a template left out
		`midpoint_resource_up{resource="OpenLDAP"}`:                              1,
		`midpoint_resource_up{resource="HR feed"}`:                               0,
		`midpoint_resource_maintenance{resource="HR feed"}`:                      1,
		`midpoint_resource_availability{resource="Never used",status="unknown"}`: 1,
		// tasks
		`midpoint_tasks{execution_state="runnable"}`:                                        5,
		`midpoint_tasks{execution_state="closed"}`:                                          300,
		`midpoint_tasks{execution_state="running"}`:                                         0,
		`midpoint_task_execution_state{state="runnable",task="Reconciliation: LDAP"}`:       1,
		`midpoint_task_last_run_result{result="partial_error",task="Reconciliation: LDAP"}`: 1,
		`midpoint_task_last_run_duration_seconds{task="Reconciliation: LDAP"}`:              150.5,
		`midpoint_task_items{outcome="success",task="Reconciliation: LDAP"}`:                117,
		`midpoint_task_items{outcome="failure",task="Reconciliation: LDAP"}`:                3,
		`midpoint_task_items{outcome="skip",task="Reconciliation: LDAP"}`:                   2,
		`midpoint_task_schedule_interval_seconds{task="Reconciliation: LDAP"}`:              900,
		`midpoint_task_recurring{task="Reconciliation: LDAP"}`:                              1,
		`midpoint_task_recurring{task="Recompute all users"}`:                               0,
		`midpoint_task_execution_state{state="suspended",task="Recompute all users"}`:       1,
		`midpoint_tasks_list_truncated`:                                                     0,
		// inventory
		`midpoint_objects{type="users"}`:                                                                           250,
		`midpoint_objects{type="roles"}`:                                                                           40,
		`midpoint_users{status="enabled"}`:                                                                         240,
		`midpoint_users{status="disabled"}`:                                                                        10,
		`midpoint_users{status="archived"}`:                                                                        0,
		`midpoint_shadows{intent="default",kind="account",resource="OpenLDAP"}`:                                    200,
		`midpoint_shadows_dead{intent="default",kind="account",resource="OpenLDAP"}`:                               4,
		`midpoint_shadows_by_situation{intent="default",kind="account",resource="OpenLDAP",situation="linked"}`:    190,
		`midpoint_shadows_by_situation{intent="default",kind="account",resource="OpenLDAP",situation="unmatched"}`: 6,
		`midpoint_shadows_by_situation{intent="default",kind="account",resource="OpenLDAP",situation="disputed"}`:  0,
		`midpoint_shadows{intent="default",kind="account",resource="HR feed"}`:                                     0,
		`midpoint_shadows{intent="group",kind="entitlement",resource="OpenLDAP"}`:                                  12,
		`midpoint_shadows{intent="ou",kind="generic",resource="OpenLDAP"}`:                                         0,
		`midpoint_shadows{intent="",kind="account",resource="Never used"}`:                                         0,
		`midpoint_cases_open`:                                     1,
		`midpoint_work_items_open`:                                2,
		`midpoint_work_item_oldest_open_timestamp_seconds`:        1797760800,
		`midpoint_certification_campaigns{state="inReviewStage"}`: 1,
		`midpoint_certification_campaigns{state="closed"}`:        1,
		`midpoint_certification_campaigns{state="created"}`:       0,
		// the exporter about itself
		`midpoint_exporter_collector_success{collector="inventory"}`: 1,
		`midpoint_exporter_collector_success{collector="actuator"}`:  1,
		`midpoint_exporter_authentication_paused`:                    0,
	})
	for name := range got {
		for _, unwanted := range []string{"LDAP template", "not_in_the_default_list", `midpoint_resource_up{resource="Never used"}`} {
			if strings.Contains(name, unwanted) {
				t.Errorf("series %s should not be exported", name)
			}
		}
	}
}

func TestInventoryRunsOnItsOwnInterval(t *testing.T) {
	fake := newFake()
	app, _ := testApp(t, fake, "-interval", "1m", "-inventory.interval", "5m")
	now := time.Now()
	app.runner.now = func() time.Time { return now }
	searches := func() int {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		count := 0
		for _, path := range fake.paths {
			if path == "POST /ws/rest/users/search" {
				count++
			}
		}
		return count
	}
	app.round(context.Background())
	first := searches()
	now = now.Add(time.Minute)
	app.round(context.Background())
	if searches() != first {
		t.Errorf("the inventory ran again after one minute")
	}
	now = now.Add(4 * time.Minute)
	app.round(context.Background())
	if searches() != 2*first {
		t.Errorf("the inventory did not run after five minutes: %d searches, want %d", searches(), 2*first)
	}
}

func TestPartialInventoryIsKept(t *testing.T) {
	fake := newFake()
	fake.denyCampaigns = true
	app, _ := testApp(t, fake)
	app.round(context.Background())
	got := gathered(t, app)
	expect(t, got, map[string]float64{
		`midpoint_objects{type="users"}`:                             250,
		`midpoint_cases_open`:                                        1,
		`midpoint_exporter_collector_success{collector="inventory"}`: 0,
	})
	if _, present := got[`midpoint_certification_campaigns{state="closed"}`]; present {
		t.Error("campaigns exported although midPoint denied them")
	}
}

func TestObjectTypesOfAResource(t *testing.T) {
	var resource map[string]any
	// as 4.11.2 shows a resource to a user who may read only the kind and the intent
	document := `{"schemaHandling":{"objectType":[{"@ns":"x","@id":2},{"@id":3,"intent":"admin"},{"@id":4,"kind":"entitlement"},{"@id":5,"kind":"generic","intent":"ou"},{"@id":6,"kind":"account","intent":"default"}]}}`
	if err := json.Unmarshal([]byte(document), &resource); err != nil {
		t.Fatal(err)
	}
	types, known := definedTypes(resource)
	want := []objectType{{"account", "default"}, {"account", "admin"}, {"entitlement", "default"}, {"generic", "ou"}}
	if !known || fmt.Sprint(types) != fmt.Sprint(want) {
		t.Errorf("object types %v (known %v), want %v", types, known, want)
	}
	if _, known := definedTypes(map[string]any{"name": "hidden"}); known {
		t.Error("a resource without schemaHandling reported as known")
	}
	if got := quoted(`a"b\c`); got != `"a\"b\\c"` {
		t.Errorf("quoted: %s", got)
	}
}

func (f *fakeMidpoint) asked(search string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, sent := range f.searches {
		if sent == search {
			count++
		}
	}
	return count
}

// A resource is asked only for the kinds it has an object type for. One that does not show its
// object types is asked for all of them, and believed for an hour when it says it has none:
// every such question is an error in midPoint's log.
func TestShadowKindsFollowTheResource(t *testing.T) {
	fake := newFake()
	app, _ := testApp(t, fake)
	now := time.Now()
	app.runner.now = func() time.Time { return now }
	inventory := app.runner.jobs[len(app.runner.jobs)-1].collector.(*inventoryCollector)
	inventory.now = func() time.Time { return now }

	const (
		hrEntitlements    = `shadows|resourceRef matches (oid = "r2") and kind = "entitlement"`
		neverEntitlements = `shadows|resourceRef matches (oid = "r3") and kind = "entitlement"`
	)
	app.round(context.Background())
	got := gathered(t, app)
	expect(t, got, map[string]float64{`midpoint_exporter_collector_success{collector="inventory"}`: 1})
	for name := range got {
		if strings.HasPrefix(name, "midpoint_shadows") && strings.Contains(name, `kind="entitlement"`) && !strings.Contains(name, "OpenLDAP") {
			t.Errorf("%s exported for a resource without entitlements", name)
		}
	}
	if fake.asked(hrEntitlements) != 0 {
		t.Error("asked for a kind the resource says it does not have")
	}
	if fake.asked(neverEntitlements) != 1 {
		t.Errorf("a resource that hides its object types was asked %d times, want 1", fake.asked(neverEntitlements))
	}

	now = now.Add(10 * time.Minute)
	app.round(context.Background())
	if fake.asked(neverEntitlements) != 1 {
		t.Error("the refused kind was asked again ten minutes later")
	}
	now = now.Add(time.Hour)
	app.round(context.Background())
	if fake.asked(neverEntitlements) != 2 {
		t.Error("the refused kind was not asked again after an hour")
	}
	expect(t, gathered(t, app), map[string]float64{`midpoint_exporter_collector_success{collector="inventory"}`: 1})
}

// A wrong password must cost midPoint one failed login, not one per request and round: midPoint
// locks a user after a few failures, and every further attempt keeps the lock on.
func TestWrongPasswordStopsAuthenticatedRequests(t *testing.T) {
	fake := newFake()
	fake.password = "changed-in-midpoint"
	app, _ := testApp(t, fake)
	now := time.Now()
	app.client.now = func() time.Time { return now }
	app.runner.now = func() time.Time { return now }

	app.round(context.Background())
	if fake.authenticated != 1 {
		t.Fatalf("%d authenticated requests after a 401, want 1", fake.authenticated)
	}
	got := gathered(t, app)
	expect(t, got, map[string]float64{
		`midpoint_up`:                                               1, // health needs no credentials
		`midpoint_probe_success{probe="rest"}`:                      0,
		`midpoint_exporter_authentication_paused`:                   1,
		`midpoint_exporter_authentication_failures_total`:           1,
		`midpoint_exporter_collector_success{collector="tasks"}`:    0,
		`midpoint_exporter_collector_success{collector="actuator"}`: 0,
	})
	if _, present := got[`midpoint_objects{type="users"}`]; present {
		t.Error("stale inventory exported")
	}

	now = now.Add(5 * time.Minute)
	app.round(context.Background())
	if fake.authenticated != 1 {
		t.Fatalf("the exporter tried again during the backoff: %d authenticated requests", fake.authenticated)
	}

	// The password is fixed and the backoff passes: everything comes back.
	fake.mu.Lock()
	fake.password = testPassword
	fake.mu.Unlock()
	now = now.Add(11 * time.Minute)
	app.round(context.Background())
	expect(t, gathered(t, app), map[string]float64{
		`midpoint_probe_success{probe="rest"}`:    1,
		`midpoint_exporter_authentication_paused`: 0,
		`midpoint_objects{type="users"}`:          250,
	})
}

// A round interrupted by shutdown changes nothing: no series dropped, no failure reported and
// nothing pushed. Otherwise every restart of the exporter would look like an outage of midPoint.
func TestShutdownInTheMiddleOfARound(t *testing.T) {
	sink := &receiver{}
	server := httptest.NewServer(sink.handler())
	defer server.Close()
	app, _ := testApp(t, newFake(), "-remote-write.url", server.URL)
	now := time.Now()
	app.runner.now = func() time.Time { return now }
	app.round(context.Background())
	queued := len(app.writer.queue)

	now = now.Add(10 * time.Minute)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	app.round(cancelled)
	expect(t, gathered(t, app), map[string]float64{
		`midpoint_up`:                    1,
		`midpoint_objects{type="users"}`: 250,
		`midpoint_exporter_collector_success{collector="probe"}`: 1,
		`midpoint_exporter_collector_success{collector="tasks"}`: 1,
	})
	if len(app.writer.queue) != queued {
		t.Errorf("an interrupted round was queued for pushing: %d entries, want %d", len(app.writer.queue), queued)
	}
}

type failingTransport struct{ attempts int }

func (f *failingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	f.attempts++
	return nil, fmt.Errorf("connection refused")
}

// A midPoint that is down costs one attempt per round, not one timeout per request.
func TestMidpointDown(t *testing.T) {
	app, _ := testApp(t, newFake())
	transport := &failingTransport{}
	app.client.http.Transport = transport
	app.round(context.Background())
	if transport.attempts != 1 {
		t.Errorf("%d requests to a midPoint that does not answer, want 1", transport.attempts)
	}
	expect(t, gathered(t, app), map[string]float64{
		`midpoint_up`:                                                0,
		`midpoint_probe_success{probe="health"}`:                     0,
		`midpoint_exporter_collector_success{collector="nodes"}`:     0,
		`midpoint_exporter_collector_success{collector="inventory"}`: 0,
	})
	later := time.Now().Add(time.Minute)
	app.runner.now = func() time.Time { return later }
	app.round(context.Background())
	if transport.attempts != 2 {
		t.Errorf("the next round did not try again: %d attempts", transport.attempts)
	}
}

// ---------------------------------------------------------------------------------------------
// remote write
// ---------------------------------------------------------------------------------------------

type pushed struct {
	labels    map[string]string
	order     []string
	value     float64
	timestamp int64
}

// decodeWriteRequest reads a remote write body the way a receiver does: snappy, then protobuf.
func decodeWriteRequest(t *testing.T, compressed []byte) []pushed {
	t.Helper()
	raw, err := snappy.Decode(nil, compressed)
	if err != nil {
		t.Fatalf("snappy: %v", err)
	}
	var result []pushed
	fields := func(message []byte, visit func(number protowire.Number, kind protowire.Type, value []byte, raw uint64)) {
		for len(message) > 0 {
			number, kind, n := protowire.ConsumeTag(message)
			if n < 0 {
				t.Fatalf("bad tag")
			}
			message = message[n:]
			switch kind {
			case protowire.BytesType:
				value, n := protowire.ConsumeBytes(message)
				visit(number, kind, value, 0)
				message = message[n:]
			case protowire.Fixed64Type:
				value, n := protowire.ConsumeFixed64(message)
				visit(number, kind, nil, value)
				message = message[n:]
			case protowire.VarintType:
				value, n := protowire.ConsumeVarint(message)
				visit(number, kind, nil, value)
				message = message[n:]
			default:
				t.Fatalf("unexpected wire type %d", kind)
			}
		}
	}
	fields(raw, func(number protowire.Number, _ protowire.Type, timeseries []byte, _ uint64) {
		if number != 1 {
			t.Fatalf("unexpected field %d in WriteRequest", number)
		}
		one := pushed{labels: map[string]string{}}
		fields(timeseries, func(number protowire.Number, _ protowire.Type, inner []byte, _ uint64) {
			switch number {
			case 1:
				var name, value string
				fields(inner, func(number protowire.Number, _ protowire.Type, content []byte, _ uint64) {
					if number == 1 {
						name = string(content)
					} else {
						value = string(content)
					}
				})
				one.labels[name] = value
				one.order = append(one.order, name)
			case 2:
				fields(inner, func(number protowire.Number, _ protowire.Type, _ []byte, raw uint64) {
					if number == 1 {
						one.value = math.Float64frombits(raw)
					} else {
						one.timestamp = int64(raw)
					}
				})
			}
		})
		result = append(result, one)
	})
	return result
}

type receiver struct {
	mu       sync.Mutex
	statuses []int // answers to give, in order; 200 afterwards
	requests []*http.Request
	bodies   [][]byte
}

func (r *receiver) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		body, _ := io.ReadAll(request.Body)
		r.mu.Lock()
		defer r.mu.Unlock()
		r.requests = append(r.requests, request)
		r.bodies = append(r.bodies, body)
		status := http.StatusNoContent
		if len(r.statuses) > 0 {
			status, r.statuses = r.statuses[0], r.statuses[1:]
		}
		w.WriteHeader(status)
	})
}

func (r *receiver) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.bodies)
}

func waitFor(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRemoteWrite(t *testing.T) {
	sink := &receiver{}
	target := httptest.NewServer(sink.handler())
	defer target.Close()
	t.Setenv("REMOTE_WRITE_PASSWORD", "push-secret")
	fake := newFake()
	app, _ := testApp(t, fake, "-remote-write.url", target.URL+"/api/v1/write", "-remote-write.username", "dmz",
		"-remote-write.labels", "environment=test,instance=midpoint-dmz", "-remote-write.headers", "X-Scope-OrgID=iam")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go app.writer.Run(ctx)

	app.round(ctx)
	waitFor(t, "the first push", func() bool { return sink.count() == 1 })
	request := sink.requests[0]
	for header, want := range map[string]string{
		"Content-Type": "application/x-protobuf", "Content-Encoding": "snappy",
		"X-Prometheus-Remote-Write-Version": "0.1.0", "X-Scope-Orgid": "iam",
	} {
		if got := request.Header.Get(header); got != want {
			t.Errorf("header %s = %q, want %q", header, got, want)
		}
	}
	if user, password, _ := request.BasicAuth(); user != "dmz" || password != "push-secret" {
		t.Errorf("basic authentication not sent as configured")
	}

	first := decodeWriteRequest(t, sink.bodies[0])
	byName := map[string]pushed{}
	for _, one := range first {
		if !sort.StringsAreSorted(one.order) {
			t.Fatalf("labels are not sorted: %v", one.order)
		}
		if one.timestamp < time.Now().Add(-time.Minute).UnixMilli() {
			t.Fatalf("timestamp %d is not in milliseconds of now", one.timestamp)
		}
		labels := make([]Label, 0, len(one.order))
		for _, name := range one.order {
			if name != "environment" && name != "instance" && name != "job" {
				labels = append(labels, Label{name, one.labels[name]})
			}
		}
		byName[seriesName(labels)] = one
	}
	users, ok := byName[`midpoint_objects{type="users"}`]
	if !ok || users.value != 250 {
		t.Fatalf("midpoint_objects{type=users} pushed as %+v", users)
	}
	if users.labels["environment"] != "test" || users.labels["instance"] != "midpoint-dmz" || users.labels["job"] != "midpoint" {
		t.Errorf("external labels: %v", users.labels)
	}

	// A collector fails: its series end with a staleness marker instead of going flat.
	fake.mu.Lock()
	fake.password = "changed"
	fake.mu.Unlock()
	app.runner.jobs[len(app.runner.jobs)-1].next = time.Time{}
	app.round(ctx)
	waitFor(t, "the second push", func() bool { return sink.count() == 2 })
	stale := false
	for _, one := range decodeWriteRequest(t, sink.bodies[1]) {
		if one.labels["__name__"] == "midpoint_objects" && one.labels["type"] == "users" {
			stale = math.Float64bits(one.value) == math.Float64bits(staleNaN)
		}
	}
	if !stale {
		t.Error("no staleness marker for a series that disappeared")
	}
	app.round(ctx)
	waitFor(t, "the third push", func() bool { return sink.count() == 3 })
	for _, one := range decodeWriteRequest(t, sink.bodies[2]) {
		if one.labels["__name__"] == "midpoint_objects" {
			t.Error("the staleness marker was sent twice")
		}
	}
}

func TestRemoteWriteRetriesAndGivesUp(t *testing.T) {
	sink := &receiver{statuses: []int{503, 429, 204, 400, 204}}
	target := httptest.NewServer(sink.handler())
	defer target.Close()
	app, _ := testApp(t, newFake(), "-remote-write.url", target.URL, "-web.listen-address", "", "-collectors", "probe")
	app.writer.retryDelay = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go app.writer.Run(ctx)

	app.round(ctx) // 503, 429, then accepted
	waitFor(t, "the retried batch", func() bool { return sink.count() == 3 })
	if string(sink.bodies[0]) != string(sink.bodies[2]) {
		t.Error("the retried request is not the same batch")
	}
	app.round(ctx) // 400: dropped, not retried
	app.round(ctx) // accepted
	waitFor(t, "the last batch", func() bool { return sink.count() == 5 })
	time.Sleep(20 * time.Millisecond)
	if sink.count() != 5 {
		t.Errorf("%d requests, want 5: a rejected batch must not be retried", sink.count())
	}
	got := gathered(t, app)
	expect(t, got, map[string]float64{
		`midpoint_exporter_remote_write_requests_total{result="success"}`:  2,
		`midpoint_exporter_remote_write_requests_total{result="retry"}`:    2,
		`midpoint_exporter_remote_write_requests_total{result="rejected"}`: 1,
		`midpoint_exporter_remote_write_queue_length`:                      0,
	})
	if got[`midpoint_exporter_remote_write_dropped_samples_total`] == 0 {
		t.Error("dropped samples not counted")
	}
}

func TestQueueIsBounded(t *testing.T) {
	app, _ := testApp(t, newFake(), "-remote-write.url", "http://127.0.0.1:1/unreachable", "-remote-write.queue-size", "3", "-collectors", "probe")
	for round := 0; round < 10; round++ {
		app.round(context.Background())
	}
	if length := len(app.writer.queue); length != 3 {
		t.Errorf("queue holds %d batches, want 3", length)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	app, _ := testApp(t, newFake())
	app.round(context.Background())
	server := httptest.NewServer(app.handler())
	defer server.Close()
	answer, err := http.Get(server.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer answer.Body.Close()
	body, _ := io.ReadAll(answer.Body)
	for _, want := range []string{
		"# TYPE midpoint_tomcat_global_request_seconds_count counter",
		"# TYPE midpoint_objects gauge",
		`midpoint_resource_up{resource="OpenLDAP"} 1`,
		"# HELP midpoint_jvm_memory_used_bytes The amount of used memory (Micrometer meter jvm.memory.used of midPoint.)",
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("/metrics lacks %q", want)
		}
	}
	if strings.Contains(string(body), "go_goroutines") {
		t.Error("the exporter's own runtime metrics are exported without being asked for")
	}
}

func TestConfig(t *testing.T) {
	t.Setenv("MIDPOINT_PASSWORD", "x")
	bad := map[string][]string{
		"no user":            {"-midpoint.url", "http://mp/midpoint"},
		"not a URL":          {"-midpoint.url", "midpoint", "-midpoint.username", "u"},
		"nothing to do":      {"-midpoint.username", "u", "-web.listen-address", ""},
		"unknown collector":  {"-midpoint.username", "u", "-collectors", "probe,everything"},
		"bad label":          {"-midpoint.username", "u", "-remote-write.url", "http://p/api/v1/write", "-remote-write.labels", "novalue"},
		"too short interval": {"-midpoint.username", "u", "-interval", "1s"},
	}
	for name, arguments := range bad {
		if _, err := parseConfig(arguments); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	config, err := parseConfig([]string{"-midpoint.url", "https://idm.example.com/midpoint", "-midpoint.username", "u", "-remote-write.url", "https://prom.example.com/api/v1/write"})
	if err != nil {
		t.Fatal(err)
	}
	labels := map[string]string{}
	for _, label := range config.RemoteWrite.Labels {
		labels[label.Name] = label.Value
	}
	if labels["job"] != "midpoint" || labels["instance"] != "idm.example.com" {
		t.Errorf("default push labels: %v", labels)
	}
}

func TestHistogramAndSummaryAreFlattened(t *testing.T) {
	name, kind := "request_seconds", dto.MetricType_HISTOGRAM
	count, sum, bound, cumulative := uint64(3), 1.5, 0.5, uint64(2)
	families := []*dto.MetricFamily{{Name: &name, Type: &kind, Metric: []*dto.Metric{{Histogram: &dto.Histogram{
		SampleCount: &count, SampleSum: &sum, Bucket: []*dto.Bucket{{UpperBound: &bound, CumulativeCount: &cumulative}},
	}}}}}
	got := map[string]float64{}
	for _, one := range seriesFromFamilies(families, []Label{{"job", "x"}}) {
		got[seriesName(one.labels)] = one.value
	}
	expect(t, got, map[string]float64{
		`request_seconds_bucket{job="x",le="0.5"}`:  2,
		`request_seconds_bucket{job="x",le="+Inf"}`: 3,
		`request_seconds_sum{job="x"}`:              1.5,
		`request_seconds_count{job="x"}`:            3,
	})
}
