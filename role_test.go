package main

import (
	"encoding/json"
	"encoding/xml"
	"os"
	"reflect"
	"testing"
)

// roleItems reads deploy/role-metrics-exporter.json: for every object type, the items the role lets
// the exporter read.
func roleItems(t *testing.T) (byType map[string]map[string]bool, byName map[string][]string) {
	t.Helper()
	raw, err := os.ReadFile("deploy/role-metrics-exporter.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Role struct {
			Authorization []struct {
				Name   string
				Object []struct{ Type string }
				Item   []string
			}
		}
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	byType, byName = map[string]map[string]bool{}, map[string][]string{}
	for _, authorization := range doc.Role.Authorization {
		byName[authorization.Name] = authorization.Item
		for _, object := range authorization.Object {
			if object.Type == "" {
				continue
			}
			if byType[object.Type] == nil {
				byType[object.Type] = map[string]bool{}
			}
			for _, item := range authorization.Item {
				byType[object.Type][item] = true
			}
		}
	}
	return byType, byName
}

// midPoint answers a search whose filter names an item the user may not read with 200 and no
// objects. A filter item missing from the role therefore never fails: it turns the metric into a
// zero. That happened with the intent of shadows, found only on a real midPoint by comparing the
// counts with the administrator's. This test ties the filters in collectors.go to the role.
func TestRoleLetsTheExporterReadWhatItFiltersBy(t *testing.T) {
	readable, _ := roleItems(t)
	filters := map[string][]string{
		"ShadowType": {"resourceRef", "kind", "intent", "dead", "synchronizationSituation"},
		"TaskType":   {"executionState", "parent"},
		"UserType":   {"activation/effectiveStatus"},
		"CaseType":   {"state"},
	}
	for objectType, items := range filters {
		for _, item := range items {
			if !readable[objectType][item] {
				t.Errorf("the role does not let the exporter read %s/%s, and a search filtering by it would count nothing", objectType, item)
			}
		}
	}
}

// The XML and the JSON file are the same role.
func TestRoleFilesAgree(t *testing.T) {
	_, fromJSON := roleItems(t)
	raw, err := os.ReadFile("deploy/role-metrics-exporter.xml")
	if err != nil {
		t.Fatal(err)
	}
	var role struct {
		Authorization []struct {
			Name string   `xml:"name"`
			Item []string `xml:"item"`
		} `xml:"authorization"`
	}
	if err := xml.Unmarshal(raw, &role); err != nil {
		t.Fatal(err)
	}
	fromXML := map[string][]string{}
	for _, authorization := range role.Authorization {
		fromXML[authorization.Name] = authorization.Item
	}
	if len(fromXML) != len(fromJSON) {
		t.Fatalf("authorizations: %d in the XML, %d in the JSON", len(fromXML), len(fromJSON))
	}
	for name, items := range fromJSON {
		if !reflect.DeepEqual(items, fromXML[name]) && (len(items) != 0 || len(fromXML[name]) != 0) {
			t.Errorf("authorization %q: items differ\n  json: %v\n  xml:  %v", name, items, fromXML[name])
		}
	}
}
