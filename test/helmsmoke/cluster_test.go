// Package helmsmoke installs the Helm chart, and the topology-3 values for the official
// NATS chart, into a kind cluster and checks what only a cluster can show: that the API
// server and Restricted Pod Security admission accept the objects, that each topology
// serves MQTT through JetStream, that Helm upgrades and rolls a release back, that the
// NATS dependency's reloader applies a configuration change, and that in a shared pod
// NATS outlives the broker's shutdown.
//
// The tests skip unless MQTTNB_HELM_SMOKE_IMAGE and MQTTNB_HELM_SMOKE_EMBEDDED_IMAGE name
// the two images built for the host (make helm-smoke). Both are retagged as the chart's
// own default image references and loaded into the cluster, so every install runs the
// shipped values unchanged. One cluster serves every test; each test has its own
// namespace, labelled to enforce the Restricted Pod Security standard.
package helmsmoke

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	chartDir        = "../../charts/mqtt-nats-broker"
	sharedPodValues = "../../docs/deploy/nats-chart-shared-pod"

	installTimeout = 8 * time.Minute
)

// env is what TestMain resolved; empty when the suite skips.
var env struct {
	helm, kind, kubectl string
	kubeconfig          string
	cluster             string
	appVersion          string
}

func TestMain(m *testing.M) {
	external, embedded := os.Getenv("MQTTNB_HELM_SMOKE_IMAGE"), os.Getenv("MQTTNB_HELM_SMOKE_EMBEDDED_IMAGE")
	if external == "" || embedded == "" {
		os.Exit(m.Run()) // every test skips
	}
	code, err := runWithCluster(m, external, embedded)
	if err != nil {
		fmt.Fprintln(os.Stderr, "helmsmoke:", err)
		os.Exit(1)
	}
	os.Exit(code)
}

func runWithCluster(m *testing.M, external, embedded string) (int, error) {
	env.helm, env.kind, env.kubectl = os.Getenv("MQTTNB_HELM"), os.Getenv("MQTTNB_KIND"), os.Getenv("MQTTNB_KUBECTL")
	if env.helm == "" || env.kind == "" || env.kubectl == "" {
		return 0, fmt.Errorf("MQTTNB_HELM, MQTTNB_KIND and MQTTNB_KUBECTL must name the binaries (make helm-smoke)")
	}
	data, err := os.ReadFile(filepath.Join(chartDir, "Chart.yaml"))
	if err != nil {
		return 0, err
	}
	var chart struct {
		AppVersion string `yaml:"appVersion"`
	}
	if err := yaml.Unmarshal(data, &chart); err != nil || chart.AppVersion == "" {
		return 0, fmt.Errorf("Chart.yaml appVersion: %v", err)
	}
	env.appVersion = chart.AppVersion

	dir, err := os.MkdirTemp("", "helmsmoke-")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(dir)
	env.kubeconfig = filepath.Join(dir, "kubeconfig")
	env.cluster = "mqttnb-helm-smoke-" + randSuffix()

	// Subnets of their own: kind's defaults (10.96.0.0/12 for Services, 10.244.0.0/16 for
	// pods) are every kubeadm cluster's, so a kind cluster run inside one routes its
	// Service traffic into the host cluster's instead.
	kindConfig := filepath.Join(dir, "kind.yaml")
	if err := os.WriteFile(kindConfig, []byte("kind: Cluster\napiVersion: kind.x-k8s.io/v1alpha4\n"+
		"networking:\n  serviceSubnet: 10.200.0.0/16\n  podSubnet: 10.210.0.0/16\n"), 0o600); err != nil {
		return 0, err
	}
	ctx := context.Background()
	if _, err := run(ctx, nil, env.kind, "create", "cluster", "--name", env.cluster, "--config", kindConfig,
		"--kubeconfig", env.kubeconfig, "--wait", "3m"); err != nil {
		return 0, err
	}
	if os.Getenv("MQTTNB_HELM_SMOKE_KEEP") == "" {
		defer func() { _, _ = run(ctx, nil, env.kind, "delete", "cluster", "--name", env.cluster) }()
	}
	// The chart's and the topology-3 values' own image references, so nothing is
	// overridden.
	repo := "ghcr.io/nberlee/mqtt-nats-broker:" + env.appVersion
	for src, dst := range map[string]string{external: repo, embedded: repo + "-embedded"} {
		if _, err := run(ctx, nil, "docker", "tag", src, dst); err != nil {
			return 0, err
		}
		if _, err := run(ctx, nil, env.kind, "load", "docker-image", dst, "--name", env.cluster); err != nil {
			return 0, err
		}
	}
	// The images the NATS chart runs, loaded from the daemon so the node pulls nothing.
	// Each is multi-platform, and pulled and saved for this host's platform alone: under
	// Docker's containerd image store a whole-image save carries the index naming every
	// platform but the blobs of the pulled one only, and kind's import, which takes all
	// platforms, then fails on a digest that is not in the archive.
	platform := "linux/" + runtime.GOARCH
	for i, img := range thirdPartyImages {
		if _, err := run(ctx, nil, "docker", "pull", "--platform", platform, img.pinned); err != nil {
			return 0, err
		}
		if _, err := run(ctx, nil, "docker", "tag", img.pinned, img.name); err != nil {
			return 0, err
		}
		archive := filepath.Join(dir, fmt.Sprintf("image-%d.tar", i))
		if _, err := run(ctx, nil, "docker", "save", "--platform", platform, "-o", archive, img.name); err != nil {
			return 0, err
		}
		if _, err := run(ctx, nil, env.kind, "load", "image-archive", archive, "--name", env.cluster); err != nil {
			return 0, err
		}
	}
	return m.Run(), nil
}

// thirdPartyImages are the images the NATS chart runs here: the server at the 2.15.4 floor
// (chart 2.15.1's default nats:2.15.1-alpine is below it, so the values override its tag)
// and chart 2.15.1's config reloader. Each is pulled by digest, since its tag can be moved, and
// then given the name the chart renders.
var thirdPartyImages = []struct{ name, pinned string }{
	{"nats:2.15.4-alpine", "nats@sha256:fa092d225d8f01cf6a2e8dd0cb51f2dc9457a4cabc47996c18eb1c0bd79aa523"},
	{"natsio/nats-server-config-reloader:0.24.0", "natsio/nats-server-config-reloader@sha256:d758a82a9c20337e46c2f7356a413faa52cf4d6b02497c3ad81f72f1ba106464"},
}

func randSuffix() string {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// run executes a command and returns its stdout; a nonzero exit is an error with stderr.
func run(ctx context.Context, stdin io.Reader, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdin = stdin
	cmd.Env = append(os.Environ(), "KUBECONFIG="+env.kubeconfig)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return stdout.String(), fmt.Errorf("%s %s: %v\n%s", name, strings.Join(args, " "), err, stderr.String())
	}
	return stdout.String(), nil
}

func skipUnlessCluster(t *testing.T) {
	t.Helper()
	if env.cluster == "" {
		t.Skip("MQTTNB_HELM_SMOKE_IMAGE / MQTTNB_HELM_SMOKE_EMBEDDED_IMAGE not set; run make helm-smoke")
	}
}

func kubectl(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), installTimeout)
	defer cancel()
	out, err := run(ctx, nil, env.kubectl, args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func helm(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), installTimeout+time.Minute)
	defer cancel()
	out, err := run(ctx, nil, env.helm, args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// namespace creates the test's namespace, enforcing Restricted Pod Security, with the
// Secrets the chart and the topology-3 values reference, and removes it afterwards.
func namespace(t *testing.T) string {
	t.Helper()
	skipUnlessCluster(t)
	ns := "smoke-" + randSuffix()
	kubectl(t, "create", "namespace", ns)
	t.Cleanup(func() {
		if t.Failed() {
			dumpNamespace(t, ns)
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, _ = run(ctx, nil, env.kubectl, "delete", "namespace", ns, "--wait=false")
	})
	kubectl(t, "label", "namespace", ns,
		"pod-security.kubernetes.io/enforce=restricted", "pod-security.kubernetes.io/enforce-version=latest")
	// Every generated credential is a letter prefix and a separator before hex: nats-server
	// parses an expanded variable as a config value, so hex digits alone ("3456789012345678",
	// "1234567e") read as a number and the account block refuses the server's own configuration.
	kubectl(t, "-n", ns, "create", "secret", "generic", "mqtt-nats-broker-nats",
		"--from-literal=user=svc-"+randSuffix(), "--from-literal=password=p-"+randSuffix()+randSuffix(),
		"--from-literal=default-user=anon-"+randSuffix(), "--from-literal=default-password=p-"+randSuffix()+randSuffix())
	kubectl(t, "-n", ns, "create", "secret", "generic", "mqtt-nats-broker-routes",
		"--from-literal=user=route", "--from-literal=password=p-"+randSuffix()+randSuffix())
	return ns
}

// diagnosticsCall bounds each kubectl process a failed test's namespace dump runs, retries
// included. There is no budget across them: every container's evidence gets its own attempt,
// whatever an earlier one cost. A dump is at most a few calls per container, on a test that has
// already failed.
const diagnosticsCall = 30 * time.Second

// termination is a container instance's end as its status records it.
type termination struct {
	Reason   string `json:"reason"`
	ExitCode int    `json:"exitCode"`
}

func (t *termination) String() string {
	if t == nil {
		return "-"
	}
	return fmt.Sprintf("%s/%d", t.Reason, t.ExitCode)
}

// containerState is the part of a pod's container status the dump reads: an OOM kill writes no
// final log line, and the namespace's deletion discards the status that records it.
type containerState struct {
	Name         string `json:"name"`
	RestartCount int    `json:"restartCount"`
	State        struct {
		Terminated *termination `json:"terminated"`
	} `json:"state"`
	LastState struct {
		Terminated *termination `json:"terminated"`
	} `json:"lastState"`
}

// podSnapshot is what the dump reads of each pod: its containers by spec, and their statuses.
type podSnapshot struct {
	Items []struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
		Spec struct {
			Containers []struct {
				Name string `json:"name"`
			} `json:"containers"`
		} `json:"spec"`
		Status struct {
			ContainerStatuses []containerState `json:"containerStatuses"`
		} `json:"status"`
	} `json:"items"`
}

// dumpNamespace logs what a failed test's namespace shows, most telling first: every
// container's status, the previous instance's log of every container that restarted (a
// crash-looping container says why only in its own log, and a restart replaces it), pods and
// events, then every container's current log. Each kubectl call has its own deadline.
func dumpNamespace(t *testing.T, ns string) {
	t.Helper()
	kubectl := func(args ...string) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), diagnosticsCall)
		defer cancel()
		return run(ctx, nil, env.kubectl, append([]string{"-n", ns}, args...)...)
	}
	var pods podSnapshot
	snapshot := func() error {
		out, err := kubectl("get", "pods", "-o", "json")
		if err == nil {
			err = json.Unmarshal([]byte(out), &pods)
		}
		return err
	}
	logStatuses := func() {
		for _, pod := range pods.Items {
			for _, c := range pod.Status.ContainerStatuses {
				t.Logf("pod/%s container %s: restarts=%d terminated=%s last-terminated=%s", pod.Metadata.Name,
					c.Name, c.RestartCount, c.State.Terminated, c.LastState.Terminated)
			}
		}
	}
	readPrevious := func(pod, container string) {
		out, err := kubectl("logs", pod, "-c", container, "--previous", "--tail=200")
		t.Logf("pod/%s container %s previous log (err=%v):\n%s", pod, container, err, out)
	}
	err := snapshot()
	if err != nil {
		err = snapshot()
	}
	if err != nil {
		t.Logf("namespace %s: reading the pods: %v", ns, err)
	} else {
		logStatuses()
		for _, pod := range pods.Items {
			for _, c := range pod.Status.ContainerStatuses {
				if c.RestartCount > 0 {
					readPrevious(pod.Metadata.Name, c.Name)
				}
			}
		}
	}
	out, listErr := kubectl("get", "pods,events", "-o", "wide")
	t.Logf("namespace %s (err=%v):\n%s", ns, listErr, out)
	if err != nil && snapshot() == nil {
		// The API answered again: the pods the failed snapshot could not name.
		logStatuses()
	}
	for _, pod := range pods.Items {
		for _, c := range pod.Spec.Containers {
			out, err := kubectl("logs", pod.Metadata.Name, "-c", c.Name, "--tail=200")
			t.Logf("pod/%s container %s log (err=%v):\n%s", pod.Metadata.Name, c.Name, err, out)
			// Again for every container, whatever was read above: it may have restarted since,
			// the early read may have failed, or the snapshot came late. None is expected.
			readPrevious(pod.Metadata.Name, c.Name)
		}
	}
	// Last, the statuses again: a container killed during the reads above (an OOM kill writes no
	// final line) is recorded only here.
	if err := snapshot(); err != nil {
		t.Logf("namespace %s: reading the pods after their logs: %v", ns, err)
	} else {
		logStatuses()
	}
}

// install installs the chart (or the NATS chart archive) as a fresh release and waits
// for every workload to be ready. The wait is the test's, not Helm's: Helm 4's watcher
// reports a release failed as soon as a pod is in CrashLoopBackOff, and a broker container
// crash-loops until its NATS is up (docs/CONFORMANCE.md, "Shared-pod startup is not
// ordered"), while its legacy waiter also waits for LoadBalancer addresses kind never
// assigns. Readiness of every replica, not the first restart, is what an install reaches.
func install(t *testing.T, ns, release, chart string, values ...string) {
	t.Helper()
	args := []string{"install", release, chart, "-n", ns}
	for _, v := range values {
		args = append(args, "-f", v)
	}
	helm(t, args...)
	waitReady(t, ns)
}

// waitReady waits until every Deployment and StatefulSet in ns has observed its spec and
// has all its replicas updated and ready.
func waitReady(t *testing.T, ns string) {
	t.Helper()
	eventually(t, installTimeout, "every workload ready", func() error {
		out := kubectl(t, "-n", ns, "get", "deployments,statefulsets", "-o",
			`jsonpath={range .items[*]}{.kind}/{.metadata.name} {.metadata.generation} {.status.observedGeneration} {.spec.replicas} {.status.updatedReplicas} {.status.readyReplicas}{"\n"}{end}`)
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			f := strings.Fields(line)
			if len(f) != 6 || f[1] != f[2] || f[3] != f[4] || f[3] != f[5] {
				return fmt.Errorf("not ready (name generation observed replicas updated ready): %s", line)
			}
		}
		return nil
	})
}

func natsChartArchive(t *testing.T) string {
	t.Helper()
	tgz, err := filepath.Glob(filepath.Join(chartDir, "charts", "nats-*.tgz"))
	if err != nil || len(tgz) != 1 {
		t.Fatalf("want the NATS chart archive from helm dependency build, got %v", tgz)
	}
	return tgz[0]
}

func chartValues(name string) string { return filepath.Join(chartDir, "ci", name) }

func writeValues(t *testing.T, body string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(file, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

// forward is a kubectl port-forward that reopens when it has ended. kubectl exits when
// the connection to its pod breaks, and a broker container restarts while its NATS
// starts (docs/CONFORMANCE.md, "Shared-pod startup is not ordered"), so a retry through
// a forward opened before such a restart would reach nothing. Each retry asks Addr.
type forward struct {
	t      *testing.T
	ns     string
	target string
	port   int
	addr   string
	ended  chan struct{}
}

// portForward forwards a local port to target's port.
func portForward(t *testing.T, ns, target string, port int) *forward {
	t.Helper()
	f := &forward{t: t, ns: ns, target: target, port: port}
	f.open()
	return f
}

// Addr is the local address of a live forward, reopening it if kubectl has exited.
func (f *forward) Addr() string {
	f.t.Helper()
	select {
	case <-f.ended:
		f.open()
	default:
	}
	return f.addr
}

func (f *forward) open() {
	t := f.t
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, env.kubectl, "-n", f.ns, "port-forward", "--address", "127.0.0.1", f.target, fmt.Sprintf(":%d", f.port))
	cmd.Env = append(os.Environ(), "KUBECONFIG="+env.kubeconfig)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	addr := make(chan string, 1)
	ended := make(chan struct{})
	go func() {
		re := regexp.MustCompile(`Forwarding from (127\.0\.0\.1:\d+)`)
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			if m := re.FindStringSubmatch(sc.Text()); m != nil {
				addr <- m[1]
				break
			}
		}
		if sc.Err() == nil {
			_, _ = io.Copy(io.Discard, out)
		}
		_ = cmd.Wait()
		close(ended)
	}()
	t.Cleanup(func() { cancel(); <-ended })
	select {
	case a := <-addr:
		f.addr, f.ended = a, ended
	case <-time.After(30 * time.Second):
		t.Fatalf("port-forward %s %d: %s", f.target, f.port, stderr.String())
	}
}

// podNames returns the names of the pods matching selector.
func podNames(t *testing.T, ns, selector string) []string {
	t.Helper()
	out := kubectl(t, "-n", ns, "get", "pods", "-l", selector, "-o", "jsonpath={.items[*].metadata.name}")
	return strings.Fields(out)
}

// eventually retries f until it returns nil or within passes.
func eventually(t *testing.T, within time.Duration, what string, f func() error) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		err := f()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %v", what, err)
		}
		time.Sleep(2 * time.Second)
	}
}
