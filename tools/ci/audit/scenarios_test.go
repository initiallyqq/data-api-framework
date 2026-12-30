package main

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"
)

func TestScenarioEvidence(t *testing.T) {
	const name = "github.com/initiallyqq/data-api-framework/test/auth/TestLogin"
	event := func(action string) string {
		return fmt.Sprintf(`{"Package":"github.com/initiallyqq/data-api-framework/test/auth","Test":"TestLogin","Action":%q}`, action)
	}
	run, pass := event("run"), event("pass")
	const start = `{"Package":"github.com/initiallyqq/data-api-framework/test/auth","Action":"start"}`
	const end = `{"Package":"github.com/initiallyqq/data-api-framework/test/auth","Action":"pass"}`
	const cached = `{"Package":"github.com/initiallyqq/data-api-framework/test/auth","Action":"output","Output":"ok github.com/initiallyqq/data-api-framework/test/auth (cached)"}`
	for _, tc := range []struct {
		list, stream string
		ok           bool
	}{
		{name, start + run + pass + end, true},
		{name, start + run + pass, false},
		{name, start + run + pass + cached + end, false},
		{name, start + end + run + pass, false},
		{name, start + run + pass + end + end, false},
		{name, start + run + pass + end + `{"Action":"fail","Package":"github.com/initiallyqq/data-api-framework/test/other"}`, false},
		{name, start + run + event("skip") + end, false},
		{name, start + run + strings.Replace(event("skip"), "TestLogin", "TestLogin/child", 1) + pass + end, false},
		{name, start + run + event("fail") + end, false},
		{name, start + run + end, false},
		{name, start + pass + end, false},
		{name, start + run + pass + pass + end, false},
		{name, start + run + pass + end + "{", false},
		{name + "\n" + name, start + run + pass + end, false},
		{"", start + run + pass + end, false},
	} {
		var summary bytes.Buffer
		err := scenarios(strings.NewReader(tc.list), strings.NewReader(tc.stream), &summary, io.Discard)
		if (err == nil) != tc.ok {
			t.Fatalf("stream %s: %v", tc.stream, err)
		}
	}
	var logs bytes.Buffer
	raw := `{"Action":"output","Output":"login_test.go:88: do-not-print"}{"Action":"fail","Package":"github.com/initiallyqq/data-api-framework/test/auth","Test":"TestOther/do-not-print"}`
	if scenarios(strings.NewReader(name), strings.NewReader(raw), io.Discard, &logs) == nil || !strings.Contains(logs.String(), "login_test.go:88") || strings.Contains(logs.String(), "do-not-print") {
		t.Fatal(logs.String())
	}
}
