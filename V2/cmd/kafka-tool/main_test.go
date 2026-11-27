package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
)

// TestConfirmNeedsExactYes. Test entry point. Checks which terminal responses count as explicit approval.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestConfirmNeedsExactYes(t *testing.T) {
	for _, input := range []string{"yes\n", "no\n", "\n", "", "y\n", "yes and no\n"} {
		var output bytes.Buffer
		got, err := confirm(t.Context(), strings.NewReader(input), &output)
		if got != (input == "yes\n") || err != nil || !strings.Contains(output.String(), "Type yes") {
			t.Fatalf("input %q result %v %v output %q", input, got, err, &output)
		}
	}
}

// TestCanceledConfirmationCannotApprove. Test entry point. Checks that a canceled approval prompt never grants permission to write.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestCanceledConfirmationCannotApprove(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if ok, err := confirm(ctx, strings.NewReader("yes\n"), io.Discard); ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled prompt returned %t %v", ok, err)
	}
}

// TestOfflineValidateAndRejectModeConflicts. Test entry point. Checks offline validation and rejects incompatible latency test modes before starting them.
// Takes Go's testing handle and reports failed assertions through it. Returns no value.
func TestOfflineValidateAndRejectModeConflicts(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), []string{"topics", "validate", "--file", "../../topic-configs/benchmark-topics.json"}, strings.NewReader(""), &out, io.Discard); err != nil || !strings.Contains(out.String(), "2 topics") {
		t.Fatalf("validate: %v %s", err, &out)
	}
	if err := run(t.Context(), []string{"test", "--with-load", "--messages", "3"}, nil, io.Discard, io.Discard); err == nil {
		t.Fatal("accepted incompatible test modes")
	}
}
