package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// What a release publishes is the files the binaries' jobs stored and three digests: the two
// images' and the chart's, as the steps that pushed them reported them. One job signs all of
// it, and the release job verifies all of it before it creates the release. Nothing runs
// release.yml before a tag, so these tests read it, and run its last step, here.

type releaseStep struct {
	ID   string            `yaml:"id"`
	Uses string            `yaml:"uses"`
	With map[string]string `yaml:"with"`
	Env  map[string]string `yaml:"env"`
	Run  string            `yaml:"run"`
}

type releaseJob struct {
	Needs   any               `yaml:"needs"`
	Outputs map[string]string `yaml:"outputs"`
	Steps   []releaseStep     `yaml:"steps"`
}

func releaseJobs(t *testing.T) map[string]releaseJob {
	t.Helper()
	b, err := os.ReadFile("../../.github/workflows/release.yml")
	if err != nil {
		t.Fatal(err)
	}
	var wf struct {
		Jobs map[string]releaseJob `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(b, &wf); err != nil {
		t.Fatal(err)
	}
	return wf.Jobs
}

// TestReleaseSignsWhatItPublishes holds the attest job to that list of artifacts, and to
// running only GitHub's own actions: it is the one job that can sign as this workflow.
func TestReleaseSignsWhatItPublishes(t *testing.T) {
	jobs := releaseJobs(t)
	for job, before := range map[string][]string{
		"attest":  {"image", "image-embedded", "chart", "binaries"},
		"release": {"attest"},
	} {
		needs, _ := jobs[job].Needs.([]any)
		for _, name := range before {
			if !slices.Contains(needs, any(name)) {
				t.Errorf("%s does not wait on %s", job, name)
			}
		}
	}
	for job, push := range map[string]struct{ id, does string }{
		"image":          {"build", "docker/build-push-action@"},
		"image-embedded": {"build", "docker/build-push-action@"},
		"chart":          {"publish", "make helm-publish"},
	} {
		if got, want := jobs[job].Outputs["digest"], "${{ steps."+push.id+".outputs.digest }}"; got != want {
			t.Errorf("%s outputs the digest %q, want %q", job, got, want)
		}
		if !slices.ContainsFunc(jobs[job].Steps, func(s releaseStep) bool {
			return s.ID == push.id && strings.Contains(s.Uses+s.Run, push.does)
		}) {
			t.Errorf("%s has no step %q that runs %s", job, push.id, push.does)
		}
	}

	const (
		images = "${{ env.REGISTRY }}/${{ env.IMAGE_NAME }}"
		chart  = "${{ env.REGISTRY }}/${{ github.repository_owner }}/charts/mqtt-nats-broker"
	)
	unsigned := map[string]bool{
		"dist/*": true,
		images + "@${{ needs.image.outputs.digest }}":          true,
		images + "@${{ needs.image-embedded.outputs.digest }}": true,
		chart + "@${{ needs.chart.outputs.digest }}":           true,
	}
	for _, s := range jobs["attest"].Steps {
		switch action, _, _ := strings.Cut(s.Uses, "@"); action {
		case "actions/attest":
			subject := s.With["subject-path"]
			if subject == "" {
				subject = s.With["subject-name"] + "@" + s.With["subject-digest"]
			}
			if !unsigned[subject] {
				t.Errorf("attest signs %q, which is not an artifact of the release or is signed twice", subject)
			}
			delete(unsigned, subject)
		case "actions/download-artifact":
		default:
			t.Errorf("attest runs %q: the job that can sign runs only GitHub's download and attest actions", s.Uses+s.Run)
		}
	}
	for subject := range unsigned {
		t.Errorf("attest does not sign %s", subject)
	}
}

// ghStub records each call. An attestation is refused for the artifact REFUSE names.
const ghStub = `#!/bin/sh
echo "$*" >> "$GH_CALLS"
case "$1 $2 $3" in "attestation verify $REFUSE") echo "Error: no attestations found" >&2; exit 1 ;; esac
`

// TestReleaseIsCreatedOnlyWhenAllOfItVerifies runs the release job's last step, as the
// workflow has it, with a gh that records its calls. The release is created after every
// file it uploads and every digest its notes name was verified against this repository,
// this workflow and this tag, and is not created when any one of them is refused, a digest
// is missing, or dist/ holds anything but the four binaries with their checksums.
func TestReleaseIsCreatedOnlyWhenAllOfItVerifies(t *testing.T) {
	const (
		tag  = "v0.1.0-alpha.2" // any version CHANGELOG.md has
		repo = "nberlee/mqtt-nats-broker"
	)
	var step releaseStep
	for _, s := range releaseJobs(t)["release"].Steps {
		if strings.Contains(s.Run, "gh release create") {
			step = s
		}
	}
	if step.Run == "" {
		t.Fatal("the release job creates no release")
	}
	digest := func(job string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(job))) }
	var files []string
	for _, platform := range []string{"darwin_amd64", "darwin_arm64", "linux_amd64", "linux_arm64"} {
		binary := "mqtt-nats-broker_" + tag + "_" + platform
		files = append(files, "dist/"+binary, "dist/"+binary+".sha256")
	}
	artifacts := append(slices.Clone(files),
		"oci://ghcr.io/"+repo+"@"+digest("image"),
		"oci://ghcr.io/"+repo+"@"+digest("image-embedded"),
		"oci://ghcr.io/nberlee/charts/mqtt-nats-broker@"+digest("chart"))

	// release runs the step and returns its output, gh calls, release notes and error.
	jobDigest := regexp.MustCompile(`^\$\{\{ needs\.([\w-]+)\.outputs\.digest \}\}$`)
	release := func(t *testing.T, refuse, missing string, change func(dir string)) (string, []string, string, error) {
		dir := t.TempDir()
		write := func(name string, content []byte, mode os.FileMode) {
			t.Helper()
			path := filepath.Join(dir, name)
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, content, mode); err != nil {
				t.Fatal(err)
			}
		}
		for _, name := range []string{"Makefile", "go.mod", "CHANGELOG.md", ".github/release_notes.py", ".github/verify_provenance.sh"} {
			b, err := os.ReadFile(filepath.Join("..", "..", name))
			if err != nil {
				t.Fatal(err)
			}
			write(name, b, 0o644)
		}
		for _, name := range files {
			if binary, ok := strings.CutSuffix(name, ".sha256"); ok {
				write(name, fmt.Appendf(nil, "%x  %s\n", sha256.Sum256([]byte(binary)), filepath.Base(binary)), 0o644)
			} else {
				write(name, []byte(name), 0o644)
			}
		}
		write("stub/gh", []byte(ghStub), 0o755)
		if change != nil {
			change(filepath.Join(dir, "dist"))
		}
		calls := filepath.Join(dir, "calls")
		cmd := exec.Command("bash", "-c", step.Run)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "PATH="+filepath.Join(dir, "stub")+":"+os.Getenv("PATH"),
			"GH_CALLS="+calls, "REFUSE="+refuse, "GITHUB_REF=refs/tags/"+tag, "GITHUB_REF_NAME="+tag,
			"GITHUB_REPOSITORY="+repo, "GITHUB_REPOSITORY_OWNER=nberlee")
		for name, value := range step.Env {
			if m := jobDigest.FindStringSubmatch(value); m != nil {
				if value = digest(m[1]); m[1] == missing {
					value = ""
				}
			}
			cmd.Env = append(cmd.Env, name+"="+value)
		}
		out, runErr := cmd.CombinedOutput()
		b, err := os.ReadFile(calls)
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		notes, err := os.ReadFile(filepath.Join(dir, "notes.md"))
		if err != nil && runErr == nil {
			t.Fatal(err)
		}
		return string(out), strings.Split(strings.TrimSpace(string(b)), "\n"), string(notes), runErr
	}

	t.Run("all-verified", func(t *testing.T) {
		out, calls, notes, err := release(t, "", "", nil)
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		var want []string
		for _, a := range artifacts {
			want = append(want, "attestation verify "+a+" --repo "+repo+
				" --signer-workflow "+repo+"/.github/workflows/release.yml"+
				" --source-ref refs/tags/"+tag+" --deny-self-hosted-runners")
		}
		if n := len(calls) - 1; !slices.Equal(calls[:n], want) {
			t.Errorf("before its last call the step ran gh with\n%s\nwant\n%s", strings.Join(calls[:n], "\n"), strings.Join(want, "\n"))
		}
		if last := calls[len(calls)-1]; !strings.HasPrefix(last, "release create "+tag+" "+strings.Join(files, " ")+" --") {
			t.Errorf("the last call is %q, want the release of exactly the verified files", last)
		}
		for _, job := range []string{"image", "image-embedded", "chart"} {
			if !strings.Contains(notes, digest(job)) {
				t.Errorf("the notes do not name the digest of %s:\n%s", job, notes)
			}
		}
	})
	refused := func(name, refuse, missing string, change func(dist string)) {
		t.Run(name, func(t *testing.T) {
			out, calls, _, err := release(t, refuse, missing, change)
			if err == nil {
				t.Errorf("the step succeeded:\n%s", out)
			}
			if refuse != "" && !strings.Contains(out, "no attestations found") {
				t.Errorf("the step failed before it verified %s:\n%s", refuse, out)
			}
			for _, call := range calls {
				if strings.HasPrefix(call, "release create") {
					t.Errorf("the release was created: gh %s", call)
				}
			}
		})
	}
	for _, a := range artifacts {
		refused("refused "+filepath.Base(a), a, "", nil)
	}
	for _, job := range []string{"image", "image-embedded", "chart"} {
		refused("no digest from "+job, "", job, nil)
	}
	must := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	binary := filepath.Base(files[0])
	refused("another binary than its checksum", "", "", func(dist string) {
		must(os.WriteFile(filepath.Join(dist, binary), []byte("other"), 0o644))
	})
	refused("a file in place of a checksum", "", "", func(dist string) {
		must(os.Rename(filepath.Join(dist, binary+".sha256"), filepath.Join(dist, "other")))
	})
	refused("a ninth file", "", "", func(dist string) {
		must(os.WriteFile(filepath.Join(dist, "other"), nil, 0o644))
	})
}
