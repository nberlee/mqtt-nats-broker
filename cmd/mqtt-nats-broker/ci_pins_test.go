package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// A tag or a branch is whatever its owner points it at today, so an action, image or package
// named by one can change what CI and a release run with no change here. This holds to a commit
// or a digest: every action, the images of docker's actions, of docker commands in a workflow
// and of the Dockerfile, and the refs the conformance suites are fetched at. It refuses the
// usual ways to install whatever is newest. It matches the text of a command, so it catches a
// slip and not a command written to get past it. CONTRIBUTING.md ("Pinned CI dependencies") lists
// every pin and what moves it.
func TestCIRunsOnlyPinnedThirdPartyCode(t *testing.T) {
	root := filepath.Join("..", "..")
	read := func(path ...string) string {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(append([]string{root}, path...)...))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	workflows, err := filepath.Glob(filepath.Join(root, ".github", "workflows", "*.y*ml"))
	if err != nil || len(workflows) == 0 {
		t.Fatalf("no workflows found: %v", err)
	}
	commits := map[string]string{} // action repository -> the commit and version every use must name
	images := map[string]string{}  // workflow env name -> the image every workflow must give it
	for _, path := range workflows {
		name := filepath.Base(path)
		var wf ciWorkflow
		if err := yaml.Unmarshal([]byte(read(".github", "workflows", name)), &wf); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for _, env := range []string{"BUILDKIT_IMAGE", "SBOM_SCANNER"} {
			image, ok := wf.Env[env]
			if !ok {
				continue
			}
			if first, seen := images[env]; seen && first != image {
				t.Errorf("%s: %s is %q here and %q in another workflow", name, env, image, first)
			}
			images[env] = image
		}
		for job, j := range wf.Jobs {
			if j.Uses != "" || j.Container != nil || j.Services != nil {
				t.Errorf("%s, job %s: a reusable workflow, container or service is a reference this test does not check", name, job)
			}
			for _, s := range j.Steps {
				at := name + ", job " + job
				if s.Uses.Value != "" {
					action, commit, _ := strings.Cut(s.Uses.Value, "@")
					// Dependabot reads the version comment, and moves it with the commit.
					if !commitID.MatchString(commit) || !versionComment.MatchString(s.Uses.LineComment) {
						t.Errorf("%s: %q %s: want a full commit and its version, @<commit> # vX.Y.Z", at, s.Uses.Value, s.Uses.LineComment)
					}
					pin := commit + " " + s.Uses.LineComment
					// One repository can hold several actions, which are released together.
					repo := action
					if parts := strings.SplitN(action, "/", 3); len(parts) == 3 {
						repo = parts[0] + "/" + parts[1]
					}
					if first, seen := commits[repo]; seen && first != pin {
						t.Errorf("%s: %s is at %s here and at %s elsewhere", at, repo, pin, first)
					}
					commits[repo] = pin
					switch action {
					case "docker/setup-buildx-action":
						// Without an image it pulls moby/buildkit:buildx-stable-1.
						opts := resolveEnv(s.With["driver-opts"], wf.Env, j.Env, s.Env)
						if image, ok := strings.CutPrefix(opts, "image="); !ok || !pinnedImage.MatchString(image) {
							t.Errorf("%s: setup-buildx with driver-opts %q: want image=<the pinned BuildKit>", at, opts)
						}
					case "github/codeql-action/init":
						// Any other value, or none, can run a CodeQL the commit does not name.
						if s.With["tools"] != "linked" {
							t.Errorf("%s: codeql-action/init with tools %q: want linked", at, s.With["tools"])
						}
					case "docker/setup-qemu-action":
						t.Errorf("%s: setup-qemu runs tonistiigi/binfmt:latest privileged, and no build here needs emulation", at)
					case "docker/build-push-action":
						// "true" pulls docker/buildkit-syft-scanner:stable-1.
						sbom := resolveEnv(s.With["sbom"], wf.Env, j.Env, s.Env)
						if image, ok := strings.CutPrefix(sbom, "generator="); sbom != "" && (!ok || !pinnedImage.MatchString(image)) {
							t.Errorf("%s: a build with sbom %q: want generator=<the pinned scanner>", at, sbom)
						}
					}
				}
				checkCommands(t, at, s.Run)
			}
		}
	}
	makefile := read("Makefile")
	checkCommands(t, "Makefile", makefile)
	for _, pin := range []struct{ file, text, assignment, want string }{
		{"Makefile", makefile, `(?m)^MQTTCONFORMANCE_REF\s*:=\s*(.*)$`, `^[0-9a-f]{40}$`},
		{"Makefile", makefile, `(?m)^RUST_VERSION\s*:=\s*(.*)$`, `^\d+\.\d+\.\d+$`},
		{"Makefile", makefile, `(?m)^NATS_CHART_SHA256\s*:=\s*(.*)$`, `^[0-9a-f]{64}$`},
		{"run.sh", read("test", "conformance", "run.sh"), `(?m)^PAHO_REF="\$\{PAHO_REF:-(.*)\}"$`, `^[0-9a-f]{40}$`},
	} {
		m := regexp.MustCompile(pin.assignment).FindAllStringSubmatch(pin.text, -1)
		if len(m) != 1 || !regexp.MustCompile(pin.want).MatchString(m[0][1]) {
			t.Errorf("%s: %s gives %q: want one assignment, matching %s", pin.file, pin.assignment, m, pin.want)
		}
	}

	stages := map[string]bool{"scratch": true}
	dockerfile := read("Dockerfile")
	for _, m := range regexp.MustCompile(`(?mi)^FROM\s+(?:--\S+\s+)*(\S+)(?:\s+AS\s+(\S+))?`).FindAllStringSubmatch(dockerfile, -1) {
		if !stages[m[1]] && !pinnedImage.MatchString(m[1]) {
			t.Errorf("the Dockerfile builds from %s, which names no digest", m[1])
		}
		if m[2] != "" {
			stages[m[2]] = true
		}
	}
	if m := regexp.MustCompile(`(?mi)^#\s*syntax\s*=\s*(\S+)`).FindStringSubmatch(dockerfile); m != nil {
		t.Errorf("the Dockerfile is built with the frontend %s: the pinned BuildKit has its own", m[1])
	}
}

// ciWorkflow is what a workflow file says of the code it runs.
type ciWorkflow struct {
	Env  map[string]string `yaml:"env"`
	Jobs map[string]struct {
		Env       map[string]string `yaml:"env"`
		Uses      string            `yaml:"uses"`
		Container any               `yaml:"container"`
		Services  any               `yaml:"services"`
		Steps     []struct {
			Env  map[string]string `yaml:"env"`
			Uses yaml.Node         `yaml:"uses"` // a node, for its comment
			With map[string]string `yaml:"with"`
			Run  string            `yaml:"run"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

var (
	commitID       = regexp.MustCompile(`^[0-9a-f]{40}$`)
	versionComment = regexp.MustCompile(`^# v\d+\.\d+\.\d+$`)
	pinnedImage    = regexp.MustCompile(`^[a-z0-9][\w./-]*(:[\w.-]+)?@sha256:[0-9a-f]{64}$`)
	envReference   = regexp.MustCompile(`\$\{\{\s*env\.(\w+)\s*\}\}`)
	// unpinnedInstall is a package or a source fetched at whatever is newest.
	unpinnedInstall = regexp.MustCompile(`\bnpm\s+(i|install|add|exec)\b|\bnpx\b|\bpip3?\s+install\b|\bgit\s+clone\b|@(latest|main|master)\b`)
	// commandEnd is what can stand between two commands of one shell line, a substitution's
	// parentheses and backquotes included.
	commandEnd = regexp.MustCompile("[;&|()`]+")
	dockerRun  = regexp.MustCompile(`\bdocker\s+(run|create|pull)\b(.*)`)
	// dockerFlags are the flags the scripts give those commands, and whether each takes the
	// next word as its value; without that the image cannot be told from a flag's value.
	dockerFlags = map[string]bool{
		"-d": false, "--rm": false,
		"-e": true, "-p": true, "-v": true, "--name": true, "--entrypoint": true,
	}
)

// resolveEnv replaces each env reference in value with what it is at a step: the step's own
// value over the job's over the workflow's.
func resolveEnv(value string, workflow, job, step map[string]string) string {
	return envReference.ReplaceAllStringFunc(value, func(ref string) string {
		name := envReference.FindStringSubmatch(ref)[1]
		for _, env := range []map[string]string{step, job, workflow} {
			if v, ok := env[name]; ok {
				return v
			}
		}
		return ""
	})
}

// checkCommands refuses, in a shell script or a makefile, an install of whatever is newest and
// a container whose image names no digest.
func checkCommands(t *testing.T, at, script string) {
	t.Helper()
	for line := range strings.SplitSeq(strings.ReplaceAll(script, "\\\n", " "), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		if m := unpinnedInstall.FindString(line); m != "" {
			t.Errorf("%s: %q installs what no pin names: %s", at, m, strings.TrimSpace(line))
		}
		for _, command := range commandEnd.Split(line, -1) {
			m := dockerRun.FindStringSubmatch(command)
			if m == nil {
				continue
			}
			words := strings.Fields(m[2])
			for len(words) > 0 && strings.HasPrefix(words[0], "-") {
				takesValue, known := dockerFlags[words[0]]
				if !known {
					t.Errorf("%s: docker %s %s: add the flag to dockerFlags", at, m[1], words[0])
				}
				words = words[1:]
				if takesValue && len(words) > 0 {
					words = words[1:]
				}
			}
			if len(words) == 0 || !pinnedImage.MatchString(words[0]) {
				t.Errorf("%s: docker %s names no image by digest: %s", at, m[1], strings.TrimSpace(line))
			}
		}
	}
}
