package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"
)

// ----------------------------------------------------------------------------------------------
// probe: is midPoint there, does it answer the REST API, which version is it
// ----------------------------------------------------------------------------------------------

type probeCollector struct{ client *Client }

func (probeCollector) Name() string { return "probe" }

// Collect never fails: an unreachable midPoint is a result (midpoint_up 0), not a missing one.
func (c probeCollector) Collect(ctx context.Context) ([]Sample, error) {
	const (
		successHelp  = "1 if the probe got the expected answer: health = /actuator/health says UP (no credentials needed), rest = /ws/rest/self answers 200 for the exporter's user."
		durationHelp = "Time midPoint took to answer the probe. A synthetic latency: one cheap request per round."
	)
	var samples []Sample

	started := time.Now()
	up := false
	if answer, err := c.client.Do(ctx, "probe", http.MethodGet, "/actuator/health", nil, false); err == nil {
		samples = append(samples, gauge("midpoint_probe_duration_seconds", durationHelp, time.Since(started).Seconds(), "probe", "health"))
		if document, err := answer.JSON(); err == nil {
			up = answer.Status == http.StatusOK && text(document, "status") == "UP"
		}
	}
	samples = append(samples,
		gauge("midpoint_up", "1 if /actuator/health of midPoint answers with status UP.", boolFloat(up)),
		gauge("midpoint_probe_success", successHelp, boolFloat(up), "probe", "health"))

	started = time.Now()
	rest := false
	if answer, err := c.client.Do(ctx, "probe", http.MethodGet, "/ws/rest/self", nil, true); err == nil {
		samples = append(samples, gauge("midpoint_probe_duration_seconds", durationHelp, time.Since(started).Seconds(), "probe", "rest"))
		rest = answer.Status == http.StatusOK
	}
	samples = append(samples, gauge("midpoint_probe_success", successHelp, boolFloat(rest), "probe", "rest"))

	if !rest {
		return samples, nil
	}
	if info, err := c.client.GetJSON(ctx, "probe", "/actuator/info"); err == nil {
		release := text(info, "version")
		if release == "" {
			release = text(info, "build", "version")
		}
		if release != "" {
			samples = append(samples, gauge("midpoint_build_info", "Version of midPoint, from /actuator/info.", 1,
				"version", release, "build", text(info, "build"), "branch", text(info, "branch")))
		}
	}
	return samples, nil
}

// ----------------------------------------------------------------------------------------------
// nodes
// ----------------------------------------------------------------------------------------------

type nodeCollector struct{ client *Client }

func (nodeCollector) Name() string { return "nodes" }

func (c nodeCollector) Collect(ctx context.Context) ([]Sample, error) {
	document, err := c.client.GetJSON(ctx, "nodes", "/ws/rest/nodes")
	if err != nil {
		return nil, err
	}
	nodes, err := objectList(document)
	if err != nil {
		return nil, err
	}
	var samples []Sample
	for _, node := range nodes {
		name := text(node, "name")
		if name == "" {
			continue
		}
		samples = append(samples,
			gauge("midpoint_node_info", "A node of the midPoint cluster, as recorded in the repository.", 1,
				"node", name, "hostname", text(node, "hostname"), "version", text(node, "build", "version"), "clustered", text(node, "clustered")),
			gauge("midpoint_node_up", "1 if the operational state of the node is up. A node that died without shutting down stays up here; watch the check-in time too.",
				boolFloat(text(node, "operationalState") == "up"), "node", name),
			gauge("midpoint_node_scheduler_running", "1 if the task scheduler of the node is running (executionState = running).",
				boolFloat(text(node, "executionState") == "running"), "node", name),
			gauge("midpoint_node_error", "1 if the node reports an error state (anything but ok), for example a clock that differs from the database.",
				boolFloat(text(node, "errorState") != "" && text(node, "errorState") != "ok"), "node", name))
		if checkIn, ok := timestamp(node, "lastCheckInTime"); ok {
			samples = append(samples, gauge("midpoint_node_last_check_in_timestamp_seconds",
				"Last time the node checked in with the repository. A live node does it every few seconds.", checkIn, "node", name))
		}
	}
	return samples, nil
}

// ----------------------------------------------------------------------------------------------
// resources
// ----------------------------------------------------------------------------------------------

type resourceCollector struct{ client *Client }

func (resourceCollector) Name() string { return "resources" }

// resources returns the resources that can be operated: templates and abstract resources exist
// only to be inherited from, and have neither an availability status nor shadows.
func resources(ctx context.Context, client *Client, collector string) ([]map[string]any, error) {
	// noFetch: read what the repository has. Without it midPoint would contact every target system.
	document, err := client.GetJSON(ctx, collector, "/ws/rest/resources?options=noFetch")
	if err != nil {
		return nil, err
	}
	all, err := objectList(document)
	if err != nil {
		return nil, err
	}
	var usable []map[string]any
	for _, resource := range all {
		if text(resource, "name") == "" || text(resource, "abstract") == "true" || text(resource, "template") == "true" {
			continue
		}
		usable = append(usable, resource)
	}
	return usable, nil
}

// objectType is the kind and intent of one object type of a resource, such as account/default or
// entitlement/group. A shadow belongs to one of them.
type objectType struct{ kind, intent string }

// definedTypes returns the object types of the resource, and false when the resource does not
// show its schema handling: the exporter's user may be allowed to read only a few items of it.
func definedTypes(resource map[string]any) ([]objectType, bool) {
	handling, ok := resource["schemaHandling"].(map[string]any)
	if !ok {
		return nil, false
	}
	var (
		types []objectType
		seen  = map[objectType]bool{}
	)
	for _, entry := range list(handling["objectType"]) {
		definition, _ := entry.(map[string]any)
		// midPoint's defaults for an object type that names neither
		found := objectType{kind: "account", intent: "default"}
		if kind := text(definition, "kind"); kind != "" {
			found.kind = kind
		}
		if intent := text(definition, "intent"); intent != "" {
			found.intent = intent
		}
		if !seen[found] {
			seen[found] = true
			types = append(types, found)
		}
	}
	return types, true
}

func (c resourceCollector) Collect(ctx context.Context) ([]Sample, error) {
	found, err := resources(ctx, c.client, "resources")
	if err != nil {
		return nil, err
	}
	var samples []Sample
	for _, resource := range found {
		name := text(resource, "name")
		status := text(resource, "operationalState", "lastAvailabilityStatus")
		if status == "" {
			status = "unknown" // never tested and never used
		} else {
			samples = append(samples, gauge("midpoint_resource_up",
				"1 if the last availability status of the resource is up, 0 if it is down or broken. Absent for a resource midPoint has never contacted. midPoint updates the status when it uses or tests the resource, not on a schedule.",
				boolFloat(status == "up"), "resource", name))
		}
		samples = append(samples,
			gauge("midpoint_resource_availability", "Last availability status of the resource (up, down, broken, unknown); the value is always 1.", 1,
				"resource", name, "status", status),
			gauge("midpoint_resource_maintenance", "1 if the resource is in maintenance mode: midPoint does not contact it and queues the operations.",
				boolFloat(text(resource, "administrativeOperationalState", "administrativeAvailabilityStatus") == "maintenance"), "resource", name))
		if changed, ok := timestamp(resource, "operationalState", "timestamp"); ok {
			samples = append(samples, gauge("midpoint_resource_availability_change_timestamp_seconds",
				"When the availability status of the resource last changed.", changed, "resource", name))
		}
	}
	return samples, nil
}

// ----------------------------------------------------------------------------------------------
// tasks
// ----------------------------------------------------------------------------------------------

type taskCollector struct {
	client *Client
	limit  int
}

func (taskCollector) Name() string { return "tasks" }

var taskExecutionStates = []string{"running", "runnable", "waiting", "suspended", "closed"}

func (c taskCollector) Collect(ctx context.Context) ([]Sample, error) {
	var samples []Sample
	for _, state := range taskExecutionStates {
		count, err := c.client.Count(ctx, "tasks", "tasks", fmt.Sprintf(`executionState = "%s"`, state), "")
		if err != nil {
			return nil, err
		}
		samples = append(samples, gauge("midpoint_tasks", "Tasks by execution state, subtasks included.", count, "execution_state", state))
	}

	// Closed tasks are history and may be many; subtasks belong to their root. The rest is listed.
	tasks, err := c.client.Search(ctx, "tasks", "tasks", `executionState != "closed" and parent not exists`, c.limit+1, "")
	if err != nil {
		return nil, err
	}
	truncated := len(tasks) > c.limit
	if truncated {
		tasks = tasks[:c.limit]
	}
	samples = append(samples, gauge("midpoint_tasks_list_truncated",
		"1 if midPoint has more open root tasks than the exporter lists one by one (flag tasks.limit).", boolFloat(truncated)))

	for _, task := range tasks {
		name := text(task, "name")
		if name == "" {
			continue
		}
		samples = append(samples, gauge("midpoint_task_execution_state",
			"Execution state of the task (running, runnable, waiting, suspended); the value is always 1. Closed tasks are not listed.", 1,
			"task", name, "state", text(task, "executionState")))
		if result := text(task, "resultStatus"); result != "" {
			samples = append(samples, gauge("midpoint_task_last_run_result",
				"Result of the last run of the task (success, warning, partial_error, fatal_error, in_progress, ...); the value is always 1.", 1,
				"task", name, "result", result))
		}
		start, hasStart := timestamp(task, "lastRunStartTimestamp")
		finish, hasFinish := timestamp(task, "lastRunFinishTimestamp")
		if hasStart {
			samples = append(samples, gauge("midpoint_task_last_run_start_timestamp_seconds", "Start of the last run of the task.", start, "task", name))
		}
		if hasFinish {
			samples = append(samples, gauge("midpoint_task_last_run_finish_timestamp_seconds",
				"End of the last run of the task, whatever its result. For a recurring task, now minus this value is how overdue it is.", finish, "task", name))
		}
		if hasStart && hasFinish && finish >= start {
			// the timestamps have milliseconds; the subtraction of two large floats has noise below that
			duration := math.Round((finish-start)*1000) / 1000
			samples = append(samples, gauge("midpoint_task_last_run_duration_seconds", "Duration of the last finished run of the task.", duration, "task", name))
		}
		if progress, ok := number(task, "progress"); ok {
			samples = append(samples, gauge("midpoint_task_progress", "Progress counter of the task. It starts from zero in every run, so it is a gauge.", progress, "task", name))
		}
		items := map[string]float64{"success": 0, "failure": 0, "skip": 0}
		countItems(lookup(task, "activityState", "activity"), items)
		for _, outcome := range []string{"success", "failure", "skip"} {
			samples = append(samples, gauge("midpoint_task_items",
				"Items the current or last run of the task processed, by outcome (success, failure, skip). Per run, not cumulative.", items[outcome],
				"task", name, "outcome", outcome))
		}
		interval, hasInterval := number(task, "schedule", "interval")
		recurring := hasInterval || text(task, "schedule", "cronLikePattern") != "" || text(task, "schedule", "recurrence") == "recurring"
		samples = append(samples, gauge("midpoint_task_recurring", "1 if the task runs on a schedule (interval or cron), 0 if it runs once.", boolFloat(recurring), "task", name))
		if hasInterval {
			samples = append(samples, gauge("midpoint_task_schedule_interval_seconds", "Interval of the task's schedule. Absent for cron schedules and single runs.", interval, "task", name))
		}
	}
	return samples, nil
}

// countItems adds up the item counters of the leaf activities. A composite activity only groups
// its children; counting it too would count every item twice.
func countItems(activity any, items map[string]float64) {
	node, ok := activity.(map[string]any)
	if !ok {
		return
	}
	if children := list(node["activity"]); len(children) > 0 {
		for _, child := range children {
			countItems(child, items)
		}
		return
	}
	for _, bucket := range []string{"committed", "uncommitted"} {
		for _, entry := range list(lookup(node, "progress", bucket)) {
			record, ok := entry.(map[string]any)
			if !ok {
				continue
			}
			outcome := text(record, "outcome", "outcome")
			if count, ok := number(record, "count"); ok && outcome != "" {
				items[outcome] += count
			}
		}
	}
}

// ----------------------------------------------------------------------------------------------
// inventory: how much of what midPoint manages
// ----------------------------------------------------------------------------------------------

type inventoryCollector struct {
	client      *Client
	types       []string
	shadowKinds []string
	// undefined remembers what a resource refused to count because it has no object type for
	// it, so that the question, an error in midPoint's log each time, is not asked again every
	// round.
	undefined map[string]time.Time
	now       func() time.Time
}

func newInventoryCollector(client *Client, types, shadowKinds []string) *inventoryCollector {
	return &inventoryCollector{client: client, types: types, shadowKinds: shadowKinds, undefined: map[string]time.Time{}, now: time.Now}
}

// undefinedKindRetry is how long a resource is believed that it has no such object type.
const undefinedKindRetry = time.Hour

func (*inventoryCollector) Name() string { return "inventory" }

var (
	userStatuses     = []string{"enabled", "disabled", "archived"}
	shadowSituations = []string{"linked", "unlinked", "unmatched", "disputed", "deleted"}
)

// Collect returns what it could read together with the errors of the parts that failed: a user
// without the right to read certification campaigns still gets the object counts.
func (c *inventoryCollector) Collect(ctx context.Context) ([]Sample, error) {
	const collector = "inventory"
	var (
		samples  []Sample
		failures []error
	)
	fail := func(what string, err error) bool {
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", what, err))
		}
		// Nothing more can succeed once the credentials are refused, midPoint is gone or the
		// exporter is shutting down.
		return errors.Is(err, ErrAuthPaused) || errors.Is(err, ErrUnreachable) || ctx.Err() != nil
	}

	for _, restType := range c.types {
		count, err := c.client.Count(ctx, collector, restType, "", "")
		if fail(restType, err) {
			return samples, errors.Join(failures...)
		}
		if err == nil {
			samples = append(samples, gauge("midpoint_objects", "Objects in the repository by type (REST name of the type).", count, "type", restType))
		}
	}

	for _, status := range userStatuses {
		count, err := c.client.Count(ctx, collector, "users", fmt.Sprintf(`activation/effectiveStatus = "%s"`, status), "")
		if fail("users "+status, err) {
			return samples, errors.Join(failures...)
		}
		if err == nil {
			samples = append(samples, gauge("midpoint_users", "Users by effective activation status (enabled, disabled, archived).", count, "status", status))
		}
	}

	found, err := resources(ctx, c.client, collector)
	if fail("resources", err) {
		return samples, errors.Join(failures...)
	}
	for _, resource := range found {
		name, oid := text(resource, "name"), text(resource, "oid")
		types, known := definedTypes(resource)
		if !known {
			// The object types are hidden from this user. Ask by kind alone, which midPoint
			// answers for the kinds that have a default object type.
			for _, kind := range c.shadowKinds {
				types = append(types, objectType{kind: kind})
			}
		}
		for _, found := range types {
			if !slices.Contains(c.shadowKinds, found.kind) {
				continue
			}
			key := oid + "/" + found.kind + "/" + found.intent
			if asked, ok := c.undefined[key]; ok && c.now().Sub(asked) < undefinedKindRetry {
				continue
			}
			shadows, stop := c.shadows(ctx, name, oid, found)
			var refused *StatusError
			if errors.As(stop, &refused) && strings.Contains(refused.Body, "No object type definition") {
				c.undefined[key] = c.now()
				continue
			}
			delete(c.undefined, key)
			samples = append(samples, shadows...)
			if stop != nil && fail("shadows of "+name, stop) {
				return samples, errors.Join(failures...)
			}
		}
	}

	if cases, err := c.cases(ctx); !fail("cases", err) && err == nil {
		samples = append(samples, cases...)
	}
	if campaigns, err := c.campaigns(ctx); !fail("certification campaigns", err) && err == nil {
		samples = append(samples, campaigns...)
	}
	return samples, errors.Join(failures...)
}

// quoted writes a value as a string literal of midPoint's query language.
func quoted(value string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(value) + `"`
}

// shadows counts the shadows of one object type on one resource. The search names the resource,
// the kind and the intent and uses noFetch, so midPoint answers from the repository and does not
// contact the resource. Without an intent midPoint counts the whole kind, which it can do only
// when the kind has a default object type.
func (c *inventoryCollector) shadows(ctx context.Context, name, oid string, of objectType) ([]Sample, error) {
	const (
		totalHelp     = "Shadows (resource objects midPoint knows about) by resource and object type (kind and intent), dead ones included."
		deadHelp      = "Dead shadows: the resource object is gone, midPoint keeps the record for a while. Many of them mean deletions that were not expected."
		situationHelp = "Shadows by synchronization situation. linked is the healthy state; unlinked, unmatched and disputed are accounts midPoint could not assign to an owner; deleted waits for cleanup."
	)
	base := fmt.Sprintf(`resourceRef matches (oid = %s) and kind = %s`, quoted(oid), quoted(of.kind))
	if of.intent != "" {
		base += " and intent = " + quoted(of.intent)
	}
	labels := []string{"resource", name, "kind", of.kind, "intent", of.intent}
	total, err := c.client.Count(ctx, "inventory", "shadows", base, "noFetch")
	if err != nil {
		return nil, err
	}
	samples := []Sample{gauge("midpoint_shadows", totalHelp, total, labels...)}
	dead := 0.0
	counts := map[string]float64{}
	if total > 0 { // nothing to break down otherwise; saves six searches per empty kind
		if dead, err = c.client.Count(ctx, "inventory", "shadows", base+" and dead = true", "noFetch"); err != nil {
			return samples, err
		}
		for _, situation := range shadowSituations {
			count, err := c.client.Count(ctx, "inventory", "shadows", fmt.Sprintf(`%s and synchronizationSituation = "%s"`, base, situation), "noFetch")
			if err != nil {
				return samples, err
			}
			counts[situation] = count
		}
	}
	samples = append(samples, gauge("midpoint_shadows_dead", deadHelp, dead, labels...))
	for _, situation := range shadowSituations {
		samples = append(samples, gauge("midpoint_shadows_by_situation", situationHelp, counts[situation], append(labels[:len(labels):len(labels)], "situation", situation)...))
	}
	return samples, nil
}

// cases reads the open cases (approvals, manual provisioning, correlation) and their work items.
func (c *inventoryCollector) cases(ctx context.Context) ([]Sample, error) {
	const limit = 1000
	open, err := c.client.Count(ctx, "inventory", "cases", `state = "open"`, "")
	if err != nil {
		return nil, err
	}
	samples := []Sample{gauge("midpoint_cases_open", "Open cases: approvals, manual provisioning operations and correlation decisions that wait for somebody.", open)}
	if open == 0 {
		return append(samples, gauge("midpoint_work_items_open", workItemsHelp, 0)), nil
	}
	cases, err := c.client.Search(ctx, "inventory", "cases", `state = "open"`, limit, "")
	if err != nil {
		return samples, err
	}
	items, oldest := 0.0, 0.0
	for _, one := range cases {
		for _, entry := range list(one["workItem"]) {
			item, ok := entry.(map[string]any)
			if !ok || text(item, "closeTimestamp") != "" {
				continue
			}
			items++
			if created, ok := timestamp(item, "createTimestamp"); ok && (oldest == 0 || created < oldest) {
				oldest = created
			}
		}
	}
	samples = append(samples, gauge("midpoint_work_items_open", workItemsHelp, items))
	if oldest > 0 {
		samples = append(samples, gauge("midpoint_work_item_oldest_open_timestamp_seconds",
			"Creation time of the oldest open work item. Now minus this value is how long somebody has been waiting. Absent when nothing is open.", oldest))
	}
	return samples, nil
}

const workItemsHelp = "Open work items in open cases: decisions that wait for a person. Read from the first 1000 open cases."

// campaigns counts the access certification campaigns by state.
func (c *inventoryCollector) campaigns(ctx context.Context) ([]Sample, error) {
	campaigns, err := c.client.Search(ctx, "inventory", "accessCertificationCampaigns", "", 1000, "")
	if err != nil {
		return nil, err
	}
	states := map[string]float64{"created": 0, "inReviewStage": 0, "reviewStageDone": 0, "inRemediation": 0, "closed": 0}
	for _, campaign := range campaigns {
		if state := text(campaign, "state"); state != "" {
			states[state]++
		}
	}
	names := make([]string, 0, len(states))
	for state := range states {
		names = append(names, state)
	}
	sort.Strings(names)
	var samples []Sample
	for _, state := range names {
		samples = append(samples, gauge("midpoint_certification_campaigns", "Access certification campaigns by state.", states[state], "state", state))
	}
	return samples, nil
}

func splitList(value string) []string {
	var parts []string
	for _, part := range strings.Split(value, ",") {
		if part = strings.TrimSpace(part); part != "" {
			parts = append(parts, part)
		}
	}
	return parts
}
