package noderunner

import "testing"

func TestRedactedHTTPRequestCookieNamesReturnsCopy(t *testing.T) {
	engine := NewWorkflowEngine()
	engine.RedactedHTTPRequestCookies = []string{"admin_session"}

	got := engine.RedactedHTTPRequestCookieNames()
	if len(got) != 1 || got[0] != "admin_session" {
		t.Fatalf("redacted cookies = %v", got)
	}
	got[0] = "mutated"
	if engine.RedactedHTTPRequestCookies[0] != "admin_session" {
		t.Fatal("method exposed mutable engine configuration")
	}
}
