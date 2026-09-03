// Command testsummary makes skipped tests visible.
//
// `go test` prints "ok <package>" for a package whose every test called
// t.Skip, which is byte-for-byte what it prints when they all passed. This repo
// gates its whole gold write path on RELAY_TEST_DATABASE_URL, so for a long time
// CI reported green while roughly a fifth of the suite never ran: 77 of 363
// tests skipped, including every test of the store, the discovery gate and the
// recovery tool. Nothing in the output said so.
//
// Two modes:
//
//	go test -json ./... | testsummary          # stream results, then summarise
//	testsummary -assert-ran results.json       # fail if gated tests skipped
//
// The second is the one that matters in CI. Providing a database is not enough
// on its own: if the service fails to start, every one of those tests goes back
// to skipping and the run goes green again, which is the exact failure being
// fixed. Asserting that the DB-backed packages ran turns that back into a
// visible failure.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
)

// dbBackedPackages must have every test RUN, never skipped, once a database is
// provided. Anything gated on something CI does not supply (the I4 docker
// harness) is deliberately absent: it is allowed to skip, and saying so here is
// what keeps this assertion honest rather than aspirational.
var dbBackedPackages = []string{
	"github.com/orion/lightgate-relay/internal/store/orion",
	"github.com/orion/lightgate-relay/internal/relay",
	"github.com/orion/lightgate-relay/internal/recovery",
}

type event struct {
	Action  string `json:"Action"`
	Package string `json:"Package"`
	Test    string `json:"Test"`
	Output  string `json:"Output"`
}

type counts struct {
	passed, failed int
	skipped        map[string][]string
}

func main() {
	assertFile := flag.String("assert-ran", "", "results file to check for skipped DB-backed tests")
	flag.Parse()

	if *assertFile != "" {
		os.Exit(assertRan(*assertFile))
	}
	os.Exit(stream())
}

func stream() int {
	c := parse(bufio.NewScanner(os.Stdin), os.Stdout)
	fmt.Printf("\n%d passed, %d failed, %d skipped\n", c.passed, c.failed, totalSkipped(c))
	if len(c.skipped) > 0 {
		fmt.Println("\nSkipped tests are NOT passed tests. Skipped by package:")
		for _, pkg := range sortedKeys(c.skipped) {
			fmt.Printf("  %-60s %d\n", pkg, len(c.skipped[pkg]))
		}
	}
	if c.failed > 0 {
		return 1
	}
	return 0
}

func assertRan(path string) int {
	f, err := os.Open(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "testsummary: %v\n", err)
		return 2
	}
	defer f.Close()

	c := parse(bufio.NewScanner(f), nil)

	var offenders []string
	for _, pkg := range dbBackedPackages {
		if n := len(c.skipped[pkg]); n > 0 {
			offenders = append(offenders, fmt.Sprintf("  %s: %d skipped (e.g. %s)", pkg, n, c.skipped[pkg][0]))
		}
	}
	if len(offenders) == 0 {
		fmt.Println("every DB-backed test ran")
		return 0
	}

	fmt.Fprintln(os.Stderr, "DB-BACKED TESTS DID NOT RUN.")
	fmt.Fprintln(os.Stderr, "These packages skip when RELAY_TEST_DATABASE_URL is unset or the database is")
	fmt.Fprintln(os.Stderr, "unreachable, and a fully-skipped package reports the same \"ok\" as a passing")
	fmt.Fprintln(os.Stderr, "one. A green run here would mean nothing. Check the database service.")
	for _, o := range offenders {
		fmt.Fprintln(os.Stderr, o)
	}
	return 1
}

func parse(s *bufio.Scanner, echo *os.File) counts {
	c := counts{skipped: map[string][]string{}}
	s.Buffer(make([]byte, 0, 1024*1024), 16*1024*1024)
	for s.Scan() {
		var e event
		if err := json.Unmarshal(s.Bytes(), &e); err != nil {
			continue
		}
		if echo != nil && e.Output != "" {
			fmt.Fprint(echo, e.Output)
		}
		if e.Test == "" {
			continue
		}
		switch e.Action {
		case "pass":
			c.passed++
		case "fail":
			c.failed++
		case "skip":
			c.skipped[e.Package] = append(c.skipped[e.Package], e.Test)
		}
	}
	return c
}

func totalSkipped(c counts) int {
	n := 0
	for _, tests := range c.skipped {
		n += len(tests)
	}
	return n
}

func sortedKeys(m map[string][]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool {
		if len(m[out[i]]) != len(m[out[j]]) {
			return len(m[out[i]]) > len(m[out[j]])
		}
		return strings.Compare(out[i], out[j]) < 0
	})
	return out
}
