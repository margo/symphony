package margo

import "testing"

func TestFormatKV(t *testing.T) {
	id := "56335cd7-c7b6-45b5-895d-41ed58087934"
	got := formatKV("Phase 1: Parsing OCI repository configuration", "packageId", id)
	want := "Phase 1: Parsing OCI repository configuration packageId 56335cd7-c7b6-45b5-895d-41ed58087934"
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}

	s := "app-1"
	if got := formatKV("x", "appId", &s); got != "x appId app-1" {
		t.Fatalf("pointer not dereferenced: %q", got)
	}

	var np *string
	if got := formatKV("x", "appId", np); got != "x appId <nil>" {
		t.Fatalf("nil pointer: %q", got)
	}
}