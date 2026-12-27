package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The vulnerability scan speaks for what ships only while every build uses the Go it scans
// with: the go line of go.mod. A workflow that names a version, or an image tag that floats
// or moves alone, would build with a Go nothing scanned. The same holds for a platform that
// is released and not scanned.
func TestEveryBuildUsesTheGoModToolchain(t *testing.T) {
	root := filepath.Join("..", "..")
	read := func(path string) []byte {
		t.Helper()
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	gomod := read(filepath.Join(root, "go.mod"))
	// setup-go prefers a toolchain line to the go line, and the scan does not read it.
	if tc := regexp.MustCompile(`(?m)^[ \t]*toolchain\s.*$`).Find(gomod); tc != nil {
		t.Errorf("go.mod has %q: the go line must be the only version", tc)
	}
	line := regexp.MustCompile(`(?m)^go (\d+\.\d+\.\d+)$`).FindSubmatch(gomod)
	if line == nil {
		t.Fatal("go.mod's go line does not name an exact patch version")
	}
	want := string(line[1])

	images := regexp.MustCompile(`(?m)^FROM\s.*\bgolang:([^\s@]+)`).FindAllSubmatch(read(filepath.Join(root, "Dockerfile")), -1)
	if len(images) == 0 {
		t.Error("the Dockerfile has no golang build stage")
	}
	for _, m := range images {
		if got := string(m[1]); got != want {
			t.Errorf("the Dockerfile builds with golang:%s, go.mod names %s", got, want)
		}
	}

	workflows, err := filepath.Glob(filepath.Join(root, ".github", "workflows", "*.y*ml"))
	if err != nil {
		t.Fatal(err)
	}
	steps := 0
	var released []string
	for _, path := range workflows {
		var wf struct {
			Jobs map[string]struct {
				Strategy struct {
					Matrix struct {
						Include []map[string]any `yaml:"include"`
					} `yaml:"matrix"`
				} `yaml:"strategy"`
				Steps []struct {
					Uses string         `yaml:"uses"`
					With map[string]any `yaml:"with"`
				} `yaml:"steps"`
			} `yaml:"jobs"`
		}
		if err := yaml.Unmarshal(read(path), &wf); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		for job, j := range wf.Jobs {
			if filepath.Base(path) == "release.yml" && job == "binaries" {
				for _, m := range j.Strategy.Matrix.Include {
					released = append(released, fmt.Sprintf("%v/%v", m["goos"], m["goarch"]))
				}
			}
			for _, s := range j.Steps {
				if !regexp.MustCompile(`^actions/setup-go@`).MatchString(s.Uses) {
					continue
				}
				steps++
				if s.With["go-version"] != nil || s.With["go-version-file"] != "go.mod" {
					t.Errorf("%s, job %s: setup-go must take its version from go.mod alone, got %v",
						filepath.Base(path), job, s.With)
				}
			}
		}
	}
	if steps == 0 {
		t.Error("no workflow sets up Go")
	}

	m := regexp.MustCompile(`(?m)^RELEASE_PLATFORMS\s*:=\s*(.+)$`).FindSubmatch(read(filepath.Join(root, "Makefile")))
	if m == nil {
		t.Fatal("the Makefile names no platforms to scan")
	}
	scanned := strings.Fields(string(m[1]))
	slices.Sort(scanned)
	slices.Sort(released)
	if len(released) == 0 || !slices.Equal(scanned, released) {
		t.Errorf("make vulncheck scans %v, release.yml builds %v", scanned, released)
	}
}
