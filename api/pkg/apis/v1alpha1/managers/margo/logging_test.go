package margo

import (
	"testing"
	"time"
)

func TestFormatKVFallback(t *testing.T) {
	got := formatKV("Phase 1", "packageId", "abc")
	if got != "Phase 1 packageId abc" {
		t.Fatalf("got %q", got)
	}
}

func TestToFields(t *testing.T) {
	s := "app-1"
	var np *string
	f := toFields("appId", &s, "nilVal", np, "d", 96*time.Millisecond)
	if f["appId"] != "app-1" || f["nilVal"] != nil || f["d"] != "96ms" {
		t.Fatalf("unexpected fields: %#v", f)
	}
}