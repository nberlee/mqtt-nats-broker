package main

import (
	"maps"
	"os"
	"path/filepath"
	"testing"

	"gopkg.in/yaml.v3"
)

// Every job's GITHUB_TOKEN can do what its permissions say, and so can whatever code the job
// runs. The workflows give their jobs read access to the repository, and a job that needs
// another grant has its own block, which replaces the workflow's: a scope it does not list is
// not granted. This holds each block to exactly what the job uses. One scope too many is a
// token that can publish from a job that only builds; one too few is a release that stops with
// its images pushed, since nothing runs release.yml before the tag.
func TestWorkflowJobsHoldOnlyTheirTokenPermissions(t *testing.T) {
	type grants = map[string]string
	want := map[string]grants{
		"ci.yml commit-images":      {"contents": "read", "packages": "write"},
		"ci.yml commit-images-main": {"actions": "read", "contents": "read", "packages": "write"},

		// Uploads the scan's results.
		"codeql.yml codeql": {"contents": "read", "security-events": "write"},

		"pr-images.yml approval-gate": {"actions": "read", "pull-requests": "read"},
		"pr-images.yml images":        {"contents": "read", "packages": "write", "pull-requests": "read"},

		"release.yml image":          {"contents": "read", "packages": "write"},
		"release.yml image-embedded": {"contents": "read", "packages": "write"},
		"release.yml chart":          {"contents": "read", "packages": "write"},
		// The one job that can sign as this workflow.
		"release.yml attest": {"attestations": "write", "id-token": "write"},
		// Reads the attestations back to verify them, and creates the release.
		"release.yml release": {"attestations": "read", "contents": "write"},
		// The wiki is a repository, pushed to with the checkout's token.
		"release.yml wiki": {"contents": "write"},
	}
	workflows, err := filepath.Glob(filepath.Join("..", "..", ".github", "workflows", "*.y*ml"))
	if err != nil || len(workflows) == 0 {
		t.Fatalf("no workflows found: %v", err)
	}
	// A block is a map of scopes; the scalar forms (read-all, write-all) grant every scope.
	decode := func(at string, block yaml.Node) grants {
		var got grants
		if err := block.Decode(&got); err != nil {
			t.Errorf("%s: permissions are not a list of scopes: %v", at, err)
		}
		return got
	}
	for _, path := range workflows {
		name := filepath.Base(path)
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var wf struct {
			Permissions yaml.Node `yaml:"permissions"`
			Jobs        map[string]struct {
				Permissions yaml.Node `yaml:"permissions"`
			} `yaml:"jobs"`
		}
		if err := yaml.Unmarshal(b, &wf); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if wf.Permissions.IsZero() {
			t.Errorf("%s sets no permissions: its jobs get the repository setting's", name)
		} else if got := decode(name, wf.Permissions); !maps.Equal(got, grants{"contents": "read"}) {
			t.Errorf("%s gives every job %v: want contents: read, and the rest in the job that needs it", name, got)
		}
		for job, j := range wf.Jobs {
			at := name + " " + job
			expected, listed := want[at]
			delete(want, at)
			switch {
			case j.Permissions.IsZero() && listed:
				t.Errorf("%s has no permissions of its own: want %v", at, expected)
			case !j.Permissions.IsZero():
				if got := decode(at, j.Permissions); !listed || !maps.Equal(got, expected) {
					t.Errorf("%s holds %v, want %v", at, got, expected)
				}
			}
		}
	}
	for at, expected := range want {
		t.Errorf("there is no job %s, which this test expects to hold %v", at, expected)
	}
}
