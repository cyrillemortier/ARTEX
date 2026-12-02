//go:build unix

package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func buildWrapBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "artex-exec-wrap")
	cmd := exec.Command("go", "build", "-o", bin, ".")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build artex-exec-wrap: %v\n%s", err, string(out))
	}
	return bin
}

func TestExecWrapWorkdirEnvAndLegacyUsage(t *testing.T) {
	bin := buildWrapBinary(t)
	subDir := filepath.Join(t.TempDir(), "sub")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Legacy invocation without --workdir / --env.
	out, err := exec.Command(bin, "5000", "--", "sh", "-c", "printf ok").CombinedOutput()
	if err != nil || string(out) != "ok" {
		t.Fatalf("legacy invocation = %q err=%v", string(out), err)
	}

	// Kubernetes invocation with --workdir and repeatable --env.
	var stdout, stderr bytes.Buffer
	c := exec.Command(bin,
		"--workdir", subDir,
		"--env", "FOO_VAR=hello",
		"--env", "BAR_VAR=z640=1",
		"5000", "--",
		"sh", "-c", `pwd && printf '%s|%s' "$FOO_VAR" "$BAR_VAR"`,
	)
	c.Stdout = &stdout
	c.Stderr = &stderr
	if err := c.Run(); err != nil {
		t.Fatalf("wrap --workdir/--env err=%v stderr=%s", err, stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("unexpected stdout lines: %q", stdout.String())
	}
	realSub, _ := filepath.EvalSymlinks(subDir)
	realGot, _ := filepath.EvalSymlinks(lines[0])
	if realGot != realSub {
		t.Fatalf("workdir = %q, want %q", realGot, realSub)
	}
	if lines[1] != "hello|z640=1" {
		t.Fatalf("env output = %q, want hello|z640=1", lines[1])
	}
}
