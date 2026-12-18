package main

import (
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// The verdicts a harness gives a fuzz case. A refusal is the invariant working; the last three are
// bugs, and an over-grant is an authorization bug.
const (
	verdictMatch      = "match"
	verdictRefused    = "refused"
	verdictOverGrant  = "over-grant"
	verdictUnderGrant = "under-grant"
	verdictError      = "error"
)

var verdicts = map[string]bool{verdictMatch: true, verdictRefused: true, verdictOverGrant: true, verdictUnderGrant: true, verdictError: true}

func failing(verdict string) bool { return verdict != verdictMatch && verdict != verdictRefused }

// fuzzLegResults is <dir>/results/<adapter>-<store>.json, written by a harness in fuzz mode.
type fuzzLegResults struct {
	Adapter string            `json:"adapter"`
	Store   string            `json:"store"`
	Variant string            `json:"variant,omitempty"`
	Results []fuzzCaseVerdict `json:"results"`
}

type fuzzCaseVerdict struct {
	PDP      string   `json:"pdp"`
	ID       string   `json:"id"`
	Verdict  string   `json:"verdict"`
	Expected []string `json:"expected,omitempty"`
	Returned []string `json:"returned,omitempty"`
	Detail   string   `json:"detail,omitempty"`
}

// leg names the leg, with the store variant it ran on (conformance/README.md, "Store variants").
func (l *fuzzLegResults) leg() string {
	if l.Variant != "" {
		return l.Adapter + " / " + l.Store + " [" + l.Variant + "]"
	}
	return l.Adapter + " / " + l.Store
}

func readLegResults(dir string) ([]*fuzzLegResults, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "results", "*.json"))
	if err != nil {
		return nil, err
	}
	var legs []*fuzzLegResults
	var errs []error
	for _, p := range paths {
		var l fuzzLegResults
		if err := decodeJSONFile(p, &l); err != nil {
			errs = append(errs, err)
			continue
		}
		if l.Adapter == "" || l.Store == "" {
			errs = append(errs, fmt.Errorf("%s: adapter and store are required", p))
		}
		for _, r := range l.Results {
			if !verdicts[r.Verdict] {
				errs = append(errs, fmt.Errorf("%s: case %s has verdict %q", p, r.ID, r.Verdict))
			}
		}
		legs = append(legs, &l)
	}
	sort.Slice(legs, func(i, j int) bool { return legs[i].leg() < legs[j].leg() })
	return legs, errors.Join(errs...)
}

func runFuzzReport(args []string) error {
	fs := flag.NewFlagSet("fuzz-report", flag.ExitOnError)
	dir := fs.String("dir", "", "the fuzz directory: manifest.json, the goldens and results/")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dir == "" {
		return errors.New("fuzz-report: -dir is required")
	}
	var m fuzzManifest
	if err := decodeJSONFile(filepath.Join(*dir, "manifest.json"), &m); err != nil {
		return err
	}
	legs, err := readLegResults(*dir)
	if err != nil {
		return err
	}
	if len(legs) == 0 {
		return fmt.Errorf("fuzz-report: no results under %s", filepath.Join(*dir, "results"))
	}
	cases, err := readFuzzCases(*dir)
	if err != nil {
		return err
	}
	report, failures := fuzzReport(m, cases, legs)
	if err := os.WriteFile(filepath.Join(*dir, "report.md"), []byte(report), 0o644); err != nil {
		return err
	}
	fmt.Print(report)
	if failures > 0 {
		return fmt.Errorf("%d fuzz failures; see %s", failures, filepath.Join(*dir, "report.md"))
	}
	return nil
}

type verdictKey struct{ pdp, id string }

type legFailure struct {
	source *fuzzLegResults
	r      fuzzCaseVerdict
}

// A case can be absent from the previous PDP. Count only the pairs recorded
// for this run, and require each leg to report each pair exactly once.
func fuzzReport(m fuzzManifest, cases []*fuzzCase, legs []*fuzzLegResults) (string, int) {
	describe := map[string]string{}
	var expected []verdictKey
	for _, fc := range cases {
		describe[fc.ID] = fc.describe()
		for _, tag := range fc.tags(m.Tags) {
			expected = append(expected, verdictKey{tag, fc.ID})
		}
	}

	byCase := map[verdictKey][]legFailure{}
	matched := map[verdictKey]bool{}
	var b strings.Builder
	failures := 0

	fmt.Fprintf(&b, "# Fuzz report: seed %d\n\n", m.Seed)
	reproduce := fmt.Sprintf("fuzz -seed %d -count %d", m.Seed, m.Count)
	if m.Rows > 0 {
		reproduce += fmt.Sprintf(" -rows %d", m.Rows)
	}
	if m.Edges > 0 {
		reproduce += fmt.Sprintf(" -edges %d", m.Edges)
	}
	if len(m.Focus) > 0 {
		var focus []string
		for prefix, x := range m.Focus {
			focus = append(focus, fmt.Sprintf("%s=%g", prefix, x))
		}
		sort.Strings(focus)
		reproduce += " -focus " + strings.Join(focus, ",")
	}
	if m.Steer != nil {
		reproduce += fmt.Sprintf(" -steer %s -steer-goal %s", strings.Join(m.Steer.From, ","), m.Steer.Goal)
		if len(m.Steer.Adapters) > 0 {
			reproduce += " -steer-adapters " + strings.Join(m.Steer.Adapters, ",")
		}
	}
	if m.Kind == "compose" {
		reproduce = fmt.Sprintf("fuzz-compose -seed %d -count %d", m.Seed, m.Count)
		if m.From != "" {
			reproduce += " -from " + m.From
		}
	}
	fmt.Fprintf(&b, "%d of %d generated cases kept (manifest.json says why the others were dropped), replayed against PDP %s. Reproduce with `go -C conformance/generator run . %s -out <dir>`.\n\n",
		m.Kept, m.Count, strings.Join(m.Tags, " and "), reproduce)
	b.WriteString("| Leg | Match | Refused | Over-grant | Under-grant | Error | Refusal rate |\n|---|---:|---:|---:|---:|---:|---:|\n")
	var invalid []string
	for _, l := range legs {
		if problem := checkVerdicts(expected, l.Results); problem != "" {
			invalid = append(invalid, fmt.Sprintf("- %s: %s", l.leg(), problem))
			failures++
		}
		n := map[string]int{}
		for _, r := range l.Results {
			n[r.Verdict]++
			k := verdictKey{r.PDP, r.ID}
			if r.Verdict == verdictMatch {
				matched[k] = true
			} else if failing(r.Verdict) {
				byCase[k] = append(byCase[k], legFailure{l, r})
			}
		}
		rate := 0.0
		if len(l.Results) > 0 {
			rate = 100 * float64(n[verdictRefused]) / float64(len(l.Results))
		}
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %d | %d | %.0f%% |\n", l.leg(), n[verdictMatch], n[verdictRefused], n[verdictOverGrant], n[verdictUnderGrant], n[verdictError], rate)
	}
	if len(invalid) > 0 {
		fmt.Fprintf(&b, "\n## Invalid legs\n\n%s\n", strings.Join(invalid, "\n"))
	}

	keys := make([]verdictKey, 0, len(byCase))
	for k := range byCase {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].id != keys[j].id {
			return keys[i].id < keys[j].id
		}
		return keys[i].pdp < keys[j].pdp
	})
	var adapter, planner []verdictKey
	for _, k := range keys {
		if !matched[k] && suspectPlanner(byCase[k]) {
			planner = append(planner, k)
			continue
		}
		adapter = append(adapter, k)
		failures += len(byCase[k])
	}

	section := func(title, lead string, ks []verdictKey) {
		if len(ks) == 0 {
			return
		}
		fmt.Fprintf(&b, "\n## %s\n\n%s\n", title, lead)
		for _, k := range ks {
			fmt.Fprintf(&b, "\n### %s (PDP %s)\n\n`%s`\n\n", k.id, k.pdp, describe[k.id])
			b.WriteString("| Leg | Verdict | Expected | Returned | Detail |\n|---|---|---|---|---|\n")
			for _, f := range byCase[k] {
				fmt.Fprintf(&b, "| %s | %s | %s | %s | %s |\n", f.source.leg(), f.r.Verdict, idList(f.r.Expected), idList(f.r.Returned), tableCell(f.r.Detail))
			}
		}
	}
	section("Adapter failures", fmt.Sprintf("%d cases, by PDP. Shrink one with `go -C conformance/generator run . fuzz-shrink -dir <dir> -case <id> -adapter <adapter> -store <store>`.", len(adapter)), adapter)
	section("Suspected planner divergences", fmt.Sprintf("%d cases, by PDP, that every leg that translated them answered with the same wrong rows. Not counted as failures: check whether the plan and `check()` disagree before blaming an adapter.", len(planner)), planner)
	if len(keys) == 0 && failures == 0 {
		b.WriteString("\nNo failures.\n")
	}
	if spots := weakSpots(cases, legs, 12); spots != "" {
		b.WriteString("\n## Weak spots\n\nPer adapter, the grammar productions, attributes and corpus atoms behind most of its refusals, counted per leg, PDP and case. A refused case is put down to its feature the adapter translated least often in this run. `fuzz -steer <this dir> -steer-goal refusals` draws these more often; the default goal, coverage, draws the features this adapter translates but was rarely checked on.\n")
		b.WriteString(spots)
	}
	return b.String(), failures
}

// checkVerdicts reports the first bad pair per leg. A duplicate can mask a
// missing case even when the number of verdicts is correct.
func checkVerdicts(expected []verdictKey, results []fuzzCaseVerdict) string {
	if len(results) == 0 {
		return "No results."
	}
	seen := make(map[verdictKey]bool, len(expected))
	for _, k := range expected {
		seen[k] = false
	}
	for _, r := range results {
		k := verdictKey{r.PDP, r.ID}
		if duplicate, ok := seen[k]; !ok {
			return fmt.Sprintf("Unexpected verdict for %s (PDP %s).", k.id, k.pdp)
		} else if duplicate {
			return fmt.Sprintf("Duplicate verdict for %s (PDP %s).", k.id, k.pdp)
		}
		seen[k] = true
	}
	for _, k := range expected {
		if !seen[k] {
			return fmt.Sprintf("Missing verdict for %s (PDP %s), reported %d of %d.", k.id, k.pdp, len(results), len(expected))
		}
	}
	return ""
}

// A second store or mapping running the same translator cannot corroborate a
// planner divergence. The Go adapters vendor one translator (ADR 0007), and
// Spring Data delegates to JPA (ADR 0013).
func translator(adapter string) string {
	switch adapter {
	case "spring-data":
		return "jpa"
	case "pgx":
		return "ent"
	default:
		return adapter
	}
}

// Called only when no leg matched. Every translating leg must report the
// same nonempty difference. Each leg already drops unheld rows from expected,
// so a difference on a capability-dependent row is still evidence.
func suspectPlanner(fails []legFailure) bool {
	translators := map[string]bool{}
	first := wrongRows(fails[0].r)
	if len(first) == 0 {
		return false
	}
	for _, f := range fails {
		if f.r.Verdict == verdictError || !maps.Equal(wrongRows(f.r), first) {
			return false
		}
		translators[translator(f.source.Adapter)] = true
	}
	return len(translators) >= 2
}

// Positive counts are extra rows, negative counts are missing rows.
func wrongRows(r fuzzCaseVerdict) map[string]int {
	diff := map[string]int{}
	for _, id := range r.Returned {
		diff[id]++
	}
	for _, id := range r.Expected {
		diff[id]--
		if diff[id] == 0 {
			delete(diff, id)
		}
	}
	return diff
}

func tableCell(s string) string {
	s = strings.ReplaceAll(strings.TrimSpace(s), "\n", " ")
	s = strings.ReplaceAll(s, "|", `\|`)
	if len(s) > 200 {
		s = s[:200] + "…"
	}
	return s
}
