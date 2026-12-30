package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestCoverageEvidence(t *testing.T) {
	const header = "mode: atomic\n"
	const line = module + "/replica/test.go:1.1,2.2 5 "
	expected := map[string]bool{"replica": true, "buildinfo": false}
	for _, bad := range []string{"", header, header + "bad", header + line + "0\n" + module + "/replica/test.go:1.1,2.2 6 1", header + "other/t.go:1.1,2.2 5 1"} {
		if coverage(strings.NewReader(bad), expected, &strings.Builder{}) == nil {
			t.Fatal("accepted incomplete coverage")
		}
	}
	var out strings.Builder
	if err := coverage(strings.NewReader(header+line+"0\n"+line+"3"), expected, &out); err != nil || !strings.Contains(out.String(), "total 5/5") || !strings.Contains(out.String(), "buildinfo N/A") {
		t.Fatal(out.String(), err)
	}
}

func TestImportPolicy(t *testing.T) {
	p := listed{Dir: ".", GoFiles: []string{"main.go"}, ImportPath: module + "/replica", Imports: []string{module + "/service"}}
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	rules := map[string][]string{"replica": nil}
	if _, err := inventory(strings.NewReader(string(raw)), rules); err == nil {
		t.Fatal("reverse edge")
	}
	rules["replica"] = []string{"service"}
	if got, err := inventory(strings.NewReader(string(raw)), rules); err != nil || !got["replica"] {
		t.Fatal(got, err)
	}
}
