package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
)

var testID = regexp.MustCompile(`^github\.com/initiallyqq/data-api-framework/(test/([a-z0-9_-]+/)+|tools/ci/audit/)Test[A-Za-z0-9_]+$`)
var location = regexp.MustCompile(`[A-Za-z0-9_]+\.go:[0-9]+(:[0-9]+)?`)

func scenarios(manifest, stream io.Reader, report, diagnostic io.Writer) error {
	var names []string
	states := map[string]string{}
	packages := map[string]string{}
	lines := bufio.NewScanner(manifest)
	for lines.Scan() {
		name := strings.TrimSpace(lines.Text())
		if !testID.MatchString(name) || states[name] != "" {
			return errors.New("invalid or repeated required scenario")
		}
		names = append(names, name)
		states[name] = "missing"
		packages[name[:strings.LastIndexByte(name, '/')]] = "missing"
	}
	if err := lines.Err(); err != nil {
		return err
	}
	if len(names) == 0 {
		return errors.New("empty scenario list")
	}
	failed := false
	skipped := map[string]bool{}
	dec := json.NewDecoder(stream)
	for {
		var event struct{ Package, Test, Action, Output string }
		err := dec.Decode(&event)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil || event.Action == "" {
			return errors.New("invalid Go test event")
		}
		name := event.Package + "/" + event.Test
		if parent, _, ok := strings.Cut(event.Test, "/"); ok && event.Action == "skip" {
			skipped[event.Package+"/"+parent] = true
		}
		if state, required := packages[event.Package]; required && event.Test == "" {
			switch event.Action {
			case "start":
				if state != "missing" {
					return fmt.Errorf("duplicate package start: %s", event.Package)
				}
				packages[event.Package] = "running"
			case "fail", "pass", "skip":
				if state != "running" {
					return fmt.Errorf("unexpected package terminal event: %s", event.Package)
				}
				packages[event.Package] = event.Action
			case "output":
				if strings.HasPrefix(event.Output, "ok") && strings.Contains(event.Output, "(cached)") {
					return fmt.Errorf("cached package: %s", event.Package)
				}
			}
		}
		if event.Action == "output" || event.Action == "build-output" {
			if source := location.FindString(event.Output); source != "" {
				fmt.Fprintln(diagnostic, source)
			}
		}
		if event.Action == "fail" || event.Action == "build-fail" {
			failed = true
			// Subtest names and arbitrary log messages can contain credentials.
			if base, _, _ := strings.Cut(event.Test, "/"); testID.MatchString(event.Package + "/" + base) {
				fmt.Fprintln(diagnostic, "FAILED", event.Package+"/"+base)
			} else {
				fmt.Fprintln(diagnostic, "Go package or build failed")
			}
		}
		state, required := states[name]
		if !required {
			continue
		}
		if packages[event.Package] != "running" {
			return fmt.Errorf("test outside package execution: %s", name)
		}
		switch event.Action {
		case "run":
			if state != "missing" {
				return fmt.Errorf("duplicate scenario %s", name)
			}
			states[name] = "running"
		case "pass", "fail", "skip":
			if state != "running" {
				return fmt.Errorf("unexpected terminal event for %s", name)
			}
			states[name] = event.Action
		}
	}
	for _, name := range names {
		if skipped[name] && states[name] == "pass" {
			states[name] = "incomplete"
		}
		if states[name] == "pass" && packages[name[:strings.LastIndexByte(name, '/')]] != "pass" {
			states[name] = "incomplete"
		}
		if _, err := fmt.Fprintln(report, name, states[name]); err != nil {
			return err
		}
		if states[name] != "pass" {
			failed = true
		}
	}
	if failed {
		return errors.New("failed tests or incomplete required scenarios")
	}
	return nil
}
