package server

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/validation"
)

func TestInstanceManagerLeaseName(t *testing.T) {
	if got, want := instanceManagerLeaseName("progressing-e2e"), "progressing-e2e-instance-manager"; got != want {
		t.Fatalf("instanceManagerLeaseName() = %q, want %q", got, want)
	}
}

func TestInstanceManagerLeaseNameLongName(t *testing.T) {
	first := strings.Repeat("a", 253)
	second := strings.Repeat("a", 252) + "b"
	firstLease := instanceManagerLeaseName(first)
	secondLease := instanceManagerLeaseName(second)

	for _, name := range []string{firstLease, secondLease} {
		if len(name) > 253 {
			t.Errorf("lease name length = %d, want at most 253: %q", len(name), name)
		}
		if problems := validation.IsDNS1123Subdomain(name); len(problems) > 0 {
			t.Errorf("lease name %q is invalid: %s", name, strings.Join(problems, ", "))
		}
	}
	if firstLease == secondLease {
		t.Fatalf("distinct MongoDB names produced the same Lease name %q", firstLease)
	}
}
