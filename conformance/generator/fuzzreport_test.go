package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFuzzReport(t *testing.T) {
	// The second case only exists on the current PDP. A count alone cannot
	// distinguish a complete leg from one that replayed the wrong case or tag.
	both := fuzzCaseVerdict{ID: "both", PDP: "current", Verdict: verdictMatch}
	previous := fuzzCaseVerdict{ID: "both", PDP: "previous", Verdict: verdictMatch}
	current := fuzzCaseVerdict{ID: "new", PDP: "current", Verdict: verdictRefused}
	leg := func(adapter, store string, results ...fuzzCaseVerdict) fuzzLegResults {
		return fuzzLegResults{Adapter: adapter, Store: store, Results: results}
	}
	over := func(adapter, store, id string) fuzzLegResults {
		r := both
		r.Verdict, r.Returned = verdictOverGrant, []string{id}
		return leg(adapter, store, previous, current, r)
	}
	full := leg("other", "db", current, previous, both)

	for _, tc := range []struct {
		name string
		legs []fuzzLegResults
		want string
		fail bool
	}{
		{"complete", []fuzzLegResults{full}, "No failures", false},
		{"partial", []fuzzLegResults{leg("a", "db", both, current)}, "Missing", true},
		{"duplicate", []fuzzLegResults{leg("a", "db", both, previous, both)}, "Duplicate", true},
		{"unexpected tag", []fuzzLegResults{leg("a", "db", both, previous,
			fuzzCaseVerdict{ID: "new", PDP: "previous", Verdict: verdictMatch})}, "Unexpected", true},
		{"same translator", []fuzzLegResults{over("a", "db", "a1"), over("a", "db+schema", "a1")}, "Adapter failures", true},
		{"shared translator", []fuzzLegResults{over("jpa", "h2", "a1"), over("spring-data", "h2", "a1")}, "Adapter failures", true},
		{"different capability rows", []fuzzLegResults{over("a", "db", "k3"), over("b", "db", "j4")}, "Adapter failures", true},
		{"matching leg", []fuzzLegResults{over("a", "db", "a1"), over("b", "db", "a1"), full}, "Adapter failures", true},
		{"agreement", []fuzzLegResults{over("a", "db", "a1"), over("b", "db", "a1")}, "Suspected planner divergences", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			write := func(name string, v any) {
				t.Helper()
				data, err := json.Marshal(v)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			write("manifest.json", fuzzManifest{Tags: []string{"current", "previous"}, Count: 2, Kept: 2})
			atom := &fnode{Op: "atom", CEL: "true"}
			write("cases.json", []fuzzCase{{ID: "both", Allow: atom}, {ID: "new", Allow: atom, PDP: []string{"current"}}})
			if err := os.Mkdir(filepath.Join(dir, "results"), 0o700); err != nil {
				t.Fatal(err)
			}
			for _, l := range tc.legs {
				write("results/"+l.Adapter+"-"+l.Store+".json", l)
			}
			err := runFuzzReport([]string{"-dir", dir})
			if (err != nil) != tc.fail {
				t.Errorf("fuzz-report returned %v, want failure = %t", err, tc.fail)
			}
			report, err := os.ReadFile(filepath.Join(dir, "report.md"))
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(report), tc.want) || tc.fail && strings.Contains(string(report), "No failures") {
				t.Errorf("expected %q in report without a misleading success claim, got %s", tc.want, report)
			}
		})
	}
}
