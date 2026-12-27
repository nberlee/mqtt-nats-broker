VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)
IMAGE   ?= ghcr.io/nberlee/mqtt-nats-broker

.PHONY: build test vet lint lint-go lint-md core-build core-test full-suite test-shard experimental-shared-qos2-tests cluster-failover-tests backup-cli-test image-smoke-external image-smoke-embedded kubernetes-render helm-check release-version helm-package chart-registry-check helm-publish helm-smoke mqtt-conformance bench-inbound bench-jspaths bench-outbound depproof vulncheck config-surface-fixture operational-interface-fixture store-format-fixture soak resource-soak run docker docker-multiarch conformance wiki tidy clean

# Paired soak knobs (see the `soak` target).
SOAK_RUNS ?= 20
SOAK_RUN  ?= TestQoS2Move
SOAK_BASE ?= HEAD
SOAK_DIR  ?= /tmp/mqtt-nats-broker-soak

# The kustomize the example deployment is rendered with (see `kubernetes-render`).
KUSTOMIZE_VERSION := v5.8.1

# The helm the chart is checked with, and the kind and kubectl its cluster install uses
# (see `helm-check` and `helm-smoke`). helm and kind are go-installed, version-pinned
# builds authenticated by the Go checksum database; kubectl is the release binary of the
# kind node's Kubernetes version, checked against the pinned digests. Helm keeps its
# cache, configuration and data under bin/, never in the user's home.
HELM_VERSION    := v4.3.1
# The natscli whose commands docs/OPERATIONS.md's backup procedure is written in
# (see `backup-cli-test`), go-installed like helm.
NATSCLI_VERSION := v0.5.1
KIND_VERSION    := v0.33.0
KUBECTL_VERSION := v1.37.0
KUBECTL_SHA256_amd64 := 6129359f4e1f3848a5572ccb0b26cf28b8ca08cef38c95a765b2f64a2c961a2f
KUBECTL_SHA256_arm64 := 922df28df248cc00a9e025f947704f1d1482de64ece54cfe57e61f19eaf1eef3
HELM_ENV := HELM_CACHE_HOME=$(CURDIR)/bin/helm-home/cache HELM_CONFIG_HOME=$(CURDIR)/bin/helm-home/config HELM_DATA_HOME=$(CURDIR)/bin/helm-home/data
# The chart's NATS dependency is fetched from a GitHub release download, which answers a
# transient 5xx now and then (a 504 failed two CI runs on 2026-11-09). Three attempts, 15 s
# apart; a persistent failure still fails the target. The archive is packaged into the
# released chart and Chart.lock pins only its version, so its bytes are checked here: an
# archive that is not NATS_CHART_SHA256, or a second one, fails the target.
NATS_CHART_SHA256 := b209c62784b1b24c714d5ff6503b4c7dd948ec187d4222beee16b579f1258cc1
HELM_DEP_BUILD = for i in 1 2 3; do $(HELM_ENV) bin/helm dependency build $(HELM_CHART) \
	&& break; [ $$i -lt 3 ] || exit 1; echo "helm dependency build failed, retrying in 15 s" >&2; sleep 15; done \
	&& echo "$(NATS_CHART_SHA256)  $$(echo $(HELM_CHART)/charts/*)" | sha256sum -c
HELM_CHART := charts/mqtt-nats-broker
# A pinned tool's install resolves its whole dependency graph outside go.sum, so every module
# is checked against the checksum database, which answered with HTTP/2 INTERNAL_ERRORs for
# at least a minute on 2026-12-11 and failed both helm jobs. Four attempts, 20 s apart;
# verification is unchanged and a persistent failure still fails the target.
GO_INSTALL_TOOL = for i in 1 2 3 4; do GOBIN=$(CURDIR)/bin go install $(1) && break; \
	[ $$i -lt 4 ] || exit 1; echo "go install $(1) failed, retrying in 20 s" >&2; sleep 20; done

# The vulnerability scan (see `vulncheck`): its pinned scanner, the platforms release.yml
# builds, and the Go of go.mod's go line. That line is the oldest Go that can build this
# commit and the exact one CI, the release and the images build with, so raising it is what
# moves all of them, and every source build, off a vulnerable standard library.
GOVULNCHECK_VERSION := v1.11.0
RELEASE_PLATFORMS   := linux/amd64 linux/arm64 darwin/amd64 darwin/arm64
GO_LINE             := $(shell awk '$$1 == "go" { print $$2 }' go.mod)

build: ## Build the binary for the host platform
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o mqtt-nats-broker ./cmd/mqtt-nats-broker

test: ## Run unit tests (default tree)
	go test -race -count=1 -timeout 30m ./...

vet: ## go vet the default tree
	go vet ./...

lint: lint-go lint-md ## Run all linters (Go and Markdown)

# Four passes, one configuration, each must be clean (issue #59):
#   1. production only: the one pass that sees a declaration only tests still reach. Every
#      pass that compiles tests counts a test caller as a use.
#   2. the default build with its tests.
#   3. the mqtt_fulltests build, where most of the package's tests live.
#   4. the experimental shared-QoS 2 build, which selects different files than pass 3 (the
#      experimental suite and the disabled twin it replaces).
lint-go: ## Run golangci-lint over production, the default tests and both tagged builds
	golangci-lint run --tests=false ./...
	golangci-lint run ./...
	golangci-lint run --build-tags=mqtt_fulltests ./...
	golangci-lint run --build-tags=mqtt_fulltests,mqtt_experimental_shared_qos2 ./...

# markdownlint-cli and every package under it come from the committed lock file, which holds
# their hashes; the install repeats only when that file changes.
MARKDOWNLINT := .github/markdownlint/node_modules
$(MARKDOWNLINT)/.package-lock.json: .github/markdownlint/package.json .github/markdownlint/package-lock.json
	npm ci --prefix .github/markdownlint --ignore-scripts --no-audit --no-fund
	@touch $@

lint-md: $(MARKDOWNLINT)/.package-lock.json ## Run markdownlint over the project's own Markdown (needs npm)
	$(MARKDOWNLINT)/.bin/markdownlint '**/*.md'

full-suite: ## Run the mqtt_fulltests build: the upstream MQTT suite and the harness-based broker tests.
	go test -tags mqtt_fulltests -timeout 60m ./internal/mqtt/

# One shard of a tagged ./internal/mqtt/ suite under -race, as CI runs it: the tests
# `go test -list` names, every SHARDS-th one starting at SHARD (0-based), so the shards
# together run each test exactly once and a new test joins a shard with no list to edit.
# The whole tagged suite in one -race process outlasts any reasonable timeout.
TEST_TAGS ?= mqtt_fulltests
SHARD     ?= 0
SHARDS    ?= 1
SHARD_TIMEOUT ?= 45m

test-shard: ## Run shard SHARD of SHARDS of the tagged suite (TEST_TAGS) under -race
	@tests=$$(go test -tags '$(TEST_TAGS)' -list '^Test' ./internal/mqtt/ | grep '^Test' \
		| awk -v s=$(SHARD) -v n=$(SHARDS) 'NR % n == s' | paste -sd'|'); \
	test -n "$$tests" || { echo "shard $(SHARD) of $(SHARDS) holds no test"; exit 1; }; \
	echo "shard $(SHARD) of $(SHARDS): $$(echo "$$tests" | tr '|' '\n' | wc -l) tests"; \
	go test -tags '$(TEST_TAGS)' -race -count=1 -timeout $(SHARD_TIMEOUT) -run "^($$tests)\$$" ./internal/mqtt/

experimental-shared-qos2-tests: ## Run the parked, non-gating shared-QoS2 suite.
	go test -tags 'mqtt_fulltests mqtt_experimental_shared_qos2' ./internal/mqtt/

cluster-failover-tests: ## Run the 3-node JetStream tests (nodes run js_ack_fc_v2): Will-outbox failover, takeover arbitration, shared group ownership, the cross-broker orphan sweep, the v2 acknowledgement-layout witness, the replicated bundle's network restore and cold copy, the QoS 1 fast path's two-broker Receive Maximum 1 restore and its restored-delivery NAK hints, the unsent marker's one-winner consumption and a stopped broker's stranded batch delivered by its successor, an embedded-NATS cluster forming from a staggered start, and readiness following a lost and regained meta quorum.
	MQTTNB_CLUSTER_FAILOVER_TESTS=1 go test -tags mqtt_fulltests -race -run '^(TestMQTTWillOutboxReplicated|TestMQTTTakeover.*Replicated|TestMQTTSharedGroup.*Replicated|TestMQTTQoS0Downgrade.*Replicated|TestMQTTAckReplyLayoutV2Replicated|TestNetworkRestoreOfAReplicatedBundle|TestColdStoreCopyOfAReplicatedBundle|TestQoS1Fast.*Replicated|TestRestoredDeliveryIsRedeliveredAtOnceOnATakeover|TestRestoredHintsReplayWithinTheReceiveMaximum|TestARefusedRestoredDeliveryKeepsItsHintForTheNextResume|TestAStaleDeliverySequencesNakRedeliversItsSource|TestMarkerConsumption.*Replicated|TestStrandedBatch.*Replicated|TestARestoredQoS2DeliveryIsRedeliveredAtOnceOnATakeover|TestRestoredQoS2Deliveries.*|TestAnUnclaimedRestoredDeliveryIsHintedByTheNextBinding|TestTheInitialReplayBudgetsRegisterHintsWithItsOwnReplays|TestARestoredSharedQoS1Delivery.*|TestOnlyAnInstalledActingRegisterEntryIsEligibleForAHint|TestAReplayTheAllowanceCutsGoesWhenCapacityReturns|TestAnOfferTheDisplacedBrokerDecidesLateReachesTheSuccessorAtOnce|TestOffersWithheldOnTheDisplacedBrokerReachTheSuccessorAtOnce|TestAnAbandonedObjectNAKsASourceOnce|TestAnOrdinaryDisconnectIsNotAbandonment)' ./internal/mqtt/
	MQTTNB_CLUSTER_FAILOVER_TESTS=1 go test -race -run '^(TestEmbeddedClusterFormsAfterFirstProbeFails|TestEmbeddedServerHealthAnswersTheMetaReplica|TestReadinessFollowsTheMetaLeaderWhileServing)$$' ./cmd/mqtt-nats-broker/

backup-cli-test: ## Run the documented backup and restore commands with the pinned natscli against a broker
	$(call GO_INSTALL_TOOL,github.com/nats-io/natscli/nats@$(NATSCLI_VERSION))
	MQTTNB_NATSCLI=$(CURDIR)/bin/nats go test -tags mqtt_fulltests -count=1 -run '^TestBackupRestoreWithNatsCLI$$' ./internal/mqtt/

depproof: ## Dependency canary: JetStream write-contract regressions plus every mutation
	./test/depproof/run.sh --matrix

# The text format is required: the others exit 0 whatever they find. Every platform is
# scanned even after one fails.
vulncheck: export GOTOOLCHAIN := go$(GO_LINE)
vulncheck: ## Fail on a known vulnerability the broker's code can reach, on every released platform
	$(call GO_INSTALL_TOOL,golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION))
	@rc=0; for p in $(RELEASE_PLATFORMS); do echo "== $$p"; \
		CGO_ENABLED=0 GOOS=$${p%/*} GOARCH=$${p#*/} bin/govulncheck -show version ./... || rc=1; \
	done; exit $$rc

config-surface-fixture: ## Regenerate internal/config/testdata/surface.txt, the pinned configuration surface, with a change to it (docs/ARCHITECTURE.md "The configuration surface")
	MQTTNB_WRITE_CONFIG_SURFACE_FIXTURE=1 go test -count 1 -run '^TestWriteConfigurationSurfaceFixture$$' ./internal/config/

operational-interface-fixture: ## Regenerate internal/operational/testdata/interface.txt, the pinned operational interface, with a change to it (docs/ARCHITECTURE.md "The operational interface")
	MQTTNB_WRITE_OPERATIONAL_INTERFACE_FIXTURE=1 go test -count 1 -run '^TestWriteOperationalInterfaceFixture$$' ./internal/operational/

store-format-fixture: ## Regenerate the golden store of the persisted format this build writes (internal/mqtt/testdata/storeformat/<format>); never for a released format — see docs/ARCHITECTURE.md "The persisted format"
	MQTTNB_WRITE_STORE_FORMAT_FIXTURE=1 GOMEMLIMIT=3000MiB go test -tags mqtt_fulltests -p 1 -count 1 -run '^TestWriteStoreFormatFixture$$' ./internal/mqtt/

bench-inbound: ## Inbound QoS 1/2 acknowledgement throughput, standalone and R3 (MQTTNB_INBOUND_ACK_BENCH_OUT=<csv> to record rows).
	MQTTNB_INBOUND_ACK_BENCH=1 GOMEMLIMIT=3000MiB go test -tags mqtt_fulltests -p 1 -count 1 -v -timeout 90m -run '^TestMQTTInboundAckThroughput$$' ./internal/mqtt/

bench-jspaths: ## JetStream request cost per MQTT operation, standalone and R3 (MQTTNB_JS_PATH_BENCH_OUT=<csv> to record rows, MQTTNB_JS_PATH_BENCH_LOADS=<a,b> to select loads).
	MQTTNB_JS_PATH_BENCH=1 GOMEMLIMIT=3000MiB go test -tags mqtt_fulltests -p 1 -count 1 -v -timeout 90m -run '^TestMQTTJetStreamPathCosts$$' ./internal/mqtt/

bench-outbound: ## Outbound QoS 1/2 delivery throughput to backlogged subscribers, standalone and R3 (MQTTNB_OUTBOUND_DELIVERY_BENCH_OUT=<csv> to record rows, MQTTNB_OUTBOUND_DELIVERY_BENCH_CASES=<a,b> to select cases).
	MQTTNB_OUTBOUND_DELIVERY_BENCH=1 GOMEMLIMIT=3000MiB go test -tags mqtt_fulltests -p 1 -count 1 -v -timeout 120m -run '^TestMQTTOutboundDeliveryThroughput$$' ./internal/mqtt/

resource-soak: ## Resource-lifetime soak, run alone: churn, failover, TLS reloads, WebSocket churn and shutdown leave every broker-owned resource at its expected count (MQTTNB_RESOURCE_SOAK_DIR=<dir> keeps the per-block heap profiles).
	MQTTNB_RESOURCE_SOAK=1 MQTTNB_CLUSTER_FAILOVER_TESTS=1 GOMEMLIMIT=3000MiB go test -tags mqtt_fulltests -p 1 -count 1 -v -timeout 90m -run '^(TestResourceChurnSingleBroker|TestResourceChurnFailover|TestResourceDisplacedDisposalCollected|TestResourceShutdownComplete|TestResourceTLSReloadChurn|TestResourceWebSocketChurn)$$' ./internal/mqtt/

soak: ## Paired flakiness soak: same gated tests on this tree vs a clean baseline
	SOAK_RUNS=$(SOAK_RUNS) SOAK_RUN='$(SOAK_RUN)' SOAK_BASE=$(SOAK_BASE) SOAK_DIR=$(SOAK_DIR) \
		./test/soak.sh

run: build ## Build and run against a local NATS on :4222 (serves MQTT on :1883)
	./mqtt-nats-broker -stream-replicas 1

docker: ## Build a single-arch image for the host
	docker build --build-arg VERSION=$(VERSION) -t $(IMAGE):$(VERSION) .

image-smoke-external: ## Build the external-NATS image for the host platform and run the container smoke test against it (needs Docker)
	docker build --build-arg VERSION=$(VERSION) -t mqtt-nats-broker:smoke-external .
	MQTTNB_IMAGE_SMOKE_IMAGE=mqtt-nats-broker:smoke-external go test -count=1 -v -timeout 15m ./test/imagesmoke/

image-smoke-embedded: ## Build the embedded-NATS image for the host platform and run its container smoke test, single node and a three-node cluster (needs Docker)
	docker build --target embedded --build-arg VERSION=$(VERSION) -t mqtt-nats-broker:smoke-embedded .
	MQTTNB_IMAGE_SMOKE_EMBEDDED_IMAGE=mqtt-nats-broker:smoke-embedded go test -count=1 -v -timeout 20m ./test/imagesmoke/

kubernetes-render: ## Render docs/deploy/kubernetes (base and TLS overlay) with the pinned kustomize and check the output against the binary
	$(call GO_INSTALL_TOOL,sigs.k8s.io/kustomize/kustomize/v5@$(KUSTOMIZE_VERSION))
	MQTTNB_KUSTOMIZE=$(CURDIR)/bin/kustomize go test -count=1 -v -run '^TestKubernetesManifestRender$$' ./cmd/mqtt-nats-broker/

helm-check: ## Lint and render the Helm chart and the topology-3 NATS chart values with the pinned helm, and check the output against the binary
	$(call GO_INSTALL_TOOL,helm.sh/helm/v4/cmd/helm@$(HELM_VERSION))
	$(HELM_ENV) bin/helm repo add --force-update nats https://nats-io.github.io/k8s/helm/charts/
	$(HELM_DEP_BUILD)
	for f in $(HELM_CHART)/ci/*.yaml; do $(HELM_ENV) bin/helm lint --strict $(HELM_CHART) -f $$f || exit 1; done
	$(HELM_ENV) bin/helm lint --strict $(HELM_CHART)/charts/nats-*.tgz -f docs/deploy/nats-chart-shared-pod/values.yaml
	$(HELM_ENV) bin/helm lint --strict $(HELM_CHART)/charts/nats-*.tgz -f docs/deploy/nats-chart-shared-pod/values.yaml -f docs/deploy/nats-chart-shared-pod/values-cluster.yaml
	$(HELM_ENV) MQTTNB_HELM=$(CURDIR)/bin/helm go test -count=1 -v -run '^(TestHelmChartStatic|TestHelmChart|TestHelmChartRefusals|TestHelmChartKeyedMaps|TestHelmChartExtensionPoints|TestNATSChartSharedPod)$$' ./cmd/mqtt-nats-broker/

# A release tag is v + a version every publisher reads the same way, checked before any of
# them runs (release.yml's version job):
#   - strict semver (no leading zeros, in the core or in a numeric prerelease identifier),
#     which is what metadata-action accepts, where helm would take loose versions;
#   - no build metadata, since an OCI tag cannot carry "+";
#   - numbers of at most nine digits, inside every parser's integer range;
#   - at most 46 characters, ending in a letter or digit: the version is in two label
#     values, which Kubernetes holds to 63 characters with alphanumeric ends. The chart's
#     helm.sh/chart is "mqtt-nats-broker-<version>" (17 + 46), which the chart would
#     otherwise truncate, and app.kubernetes.io/version is the version itself. Its other
#     consumers are looser: the image tags (the embedded one 9 longer, Docker allows 128),
#     the binaries' file names and main.version;
#   - not ending in "-embedded": the embedded image's tags are the external image's with
#     that suffix in the same repository, so release X-embedded would publish its
#     external image at the tag release X gave its embedded one.
RELEASE_NUM    := (0|[1-9][0-9]{0,8})
RELEASE_PREID  := ($(RELEASE_NUM)|[0-9]*[A-Za-z-][0-9A-Za-z-]*)
RELEASE_TAG_RE := ^v$(RELEASE_NUM)\.$(RELEASE_NUM)\.$(RELEASE_NUM)(-$(RELEASE_PREID)(\.$(RELEASE_PREID))*)?$$

# The tag is read from stdin, never from a make argument: a git tag may contain dollar signs and
# parentheses, which make would expand, and nothing reaches make or the shell as code
# before this check has passed.
release-version: ## Print the release version of the tag on stdin, or refuse a tag that is not a release tag
	@IFS= read -r t; rest=$$(wc -c); printf '%s' "$$t" | grep -Eqx '$(RELEASE_TAG_RE)' && [ "$$rest" -eq 0 ] \
		&& [ $${#t} -le 47 ] && printf '%s' "$$t" | grep -q '[0-9A-Za-z]$$' && ! printf '%s' "$$t" | grep -q -- '-embedded$$' \
		|| { printf 'not a release tag: "%s" (want one line vMAJOR.MINOR.PATCH[-PRERELEASE]: strict semver, numbers of at most 9 digits, no build metadata, at most 46 characters after the v, ending in a letter or digit, not ending in -embedded)\n' "$$t" >&2; exit 1; }; \
	printf '%s\n' "$${t#v}"

# The chart is packaged with the release's version as both its version and its appVersion,
# which is the image tag a default install pulls.
helm-package: ## Package the Helm chart for the release tag TAG into bin/helm-package and check the archive
	v=$$(printf '%s\n' '$(TAG)' | $(MAKE) -s release-version) || exit 1; \
	{ $(call GO_INSTALL_TOOL,helm.sh/helm/v4/cmd/helm@$(HELM_VERSION)); } && \
	$(HELM_ENV) bin/helm repo add --force-update nats https://nats-io.github.io/k8s/helm/charts/ && \
	{ $(HELM_DEP_BUILD); } && \
	rm -rf bin/helm-package && \
	$(HELM_ENV) bin/helm package $(HELM_CHART) --version "$$v" --app-version "$$v" -d bin/helm-package && \
	$(HELM_ENV) MQTTNB_HELM=$(CURDIR)/bin/helm MQTTNB_HELM_PACKAGE=$(CURDIR)/bin/helm-package/mqtt-nats-broker-$$v.tgz \
		MQTTNB_HELM_PACKAGE_VERSION="$$v" MQTTNB_HELM_CHART_REGISTRY='$(CHART_REGISTRY)' \
		go test -count=1 -v -run '^TestHelmChartPackage$$' ./cmd/mqtt-nats-broker/

# Publishes the archive helm-package built and checked: logs in with the same helm
# configuration the push reads, pushes, and checks what the registry serves back. The
# registry must be canonical (OCI repository-name components, no empty or dot segment, no
# trailing slash), so that the repository helm push resolves with path.Join, the one the
# collision check compares, and the one pulled back are the same string.
CHART_REGISTRY_RE := ^oci://[^/]+(/[a-z0-9]+([._-][a-z0-9]+)*)+$$
chart-registry-check:
	@printf '%s\n' '$(CHART_REGISTRY)' | grep -Eqx '$(CHART_REGISTRY_RE)' \
		|| { echo 'not a canonical chart registry: "$(CHART_REGISTRY)" (want oci://<host>/<path>, lowercase OCI path components, no empty or dot segments, no trailing slash)' >&2; exit 1; }

# The digest helm push reports is written to bin/helm-package/digest: it is what the release
# signs, and the chart pulled back by its version must have it.
helm-publish: chart-registry-check helm-package ## Push the packaged chart to CHART_REGISTRY (oci://...) and check the chart pulled back
	@v=$$(printf '%s\n' '$(TAG)' | $(MAKE) -s release-version) || exit 1; \
	if [ -n '$(HELM_REGISTRY_USER)' ]; then \
		host=$$(echo '$(CHART_REGISTRY)' | sed 's|^oci://||; s|/.*||'); \
		printf '%s' "$$HELM_REGISTRY_PASSWORD" | $(HELM_ENV) bin/helm registry login "$$host" $(HELM_PUSH_FLAGS) \
			--username '$(HELM_REGISTRY_USER)' --password-stdin || exit 1; \
	fi; \
	pushed=$$($(HELM_ENV) bin/helm push bin/helm-package/mqtt-nats-broker-$$v.tgz '$(CHART_REGISTRY)' $(HELM_PUSH_FLAGS) 2>&1) \
		|| { printf '%s\n' "$$pushed" >&2; exit 1; }; \
	printf '%s\n' "$$pushed"; \
	digest=$$(printf '%s\n' "$$pushed" | sed -n 's/^Digest: //p'); \
	expr "$$digest" : 'sha256:[0-9a-f]\{64\}$$' > /dev/null \
		|| { echo "helm push reported no digest: \"$$digest\"" >&2; exit 1; }; \
	printf '%s\n' "$$digest" > bin/helm-package/digest; \
	$(HELM_ENV) MQTTNB_HELM=$(CURDIR)/bin/helm MQTTNB_HELM_PACKAGE='$(CHART_REGISTRY)/mqtt-nats-broker' \
		MQTTNB_HELM_PACKAGE_VERSION="$$v" MQTTNB_HELM_PACKAGE_DIGEST="$$digest" MQTTNB_HELM_CHART_REGISTRY='$(CHART_REGISTRY)' MQTTNB_HELM_REGISTRY_FLAGS='$(HELM_PUSH_FLAGS)' \
		go test -count=1 -v -run '^TestHelmChartPackage$$' ./cmd/mqtt-nats-broker/

helm-smoke: helm-check ## Install the chart in a kind cluster, every topology, with both images built for the host (needs Docker)
	$(call GO_INSTALL_TOOL,sigs.k8s.io/kind@$(KIND_VERSION))
	arch=$$(go env GOARCH); want=$$(case $$arch in amd64) echo $(KUBECTL_SHA256_amd64);; arm64) echo $(KUBECTL_SHA256_arm64);; esac); \
	if ! echo "$$want  bin/kubectl" | sha256sum -c --status 2>/dev/null; then \
		curl -fsSL -o bin/kubectl https://dl.k8s.io/release/$(KUBECTL_VERSION)/bin/linux/$$arch/kubectl && \
		echo "$$want  bin/kubectl" | sha256sum -c && chmod 0755 bin/kubectl; fi
	docker build --build-arg VERSION=$(VERSION) -t mqtt-nats-broker:helm-smoke .
	docker build --target embedded --build-arg VERSION=$(VERSION) -t mqtt-nats-broker:helm-smoke-embedded .
	$(HELM_ENV) MQTTNB_HELM=$(CURDIR)/bin/helm MQTTNB_KIND=$(CURDIR)/bin/kind MQTTNB_KUBECTL=$(CURDIR)/bin/kubectl \
		MQTTNB_HELM_SMOKE_IMAGE=mqtt-nats-broker:helm-smoke MQTTNB_HELM_SMOKE_EMBEDDED_IMAGE=mqtt-nats-broker:helm-smoke-embedded \
		go test -count=1 -v -timeout 60m ./test/helmsmoke/

docker-multiarch: ## Build (and optionally push) the multi-arch image
	docker buildx build --platform linux/amd64,linux/arm64 \
		--build-arg VERSION=$(VERSION) -t $(IMAGE):$(VERSION) .

# Where `make wiki` renders a local preview: a new temporary directory unless WIKI_OUT
# names one, which must be absent or empty and outside the checkout, so neither
# markdownlint nor git sees generated pages. Nothing is deleted: wikigen refuses an
# output it could misplace. The release job renders and publishes on its own.
WIKI_OUT ?= $(shell mktemp -d)

wiki: ## Render the GitHub Wiki from docs/ for a local preview (WIKI_OUT=<absent or empty dir>; docs/WIKI.md lists the pages)
	go run ./cmd/wikigen render -out '$(WIKI_OUT)'


# The OASIS conformance suite CI runs, at one commit, and the Rust it is built with. Move the
# commit deliberately, and re-run the baseline.
MQTTCONFORMANCE_REF := e15945187a48796e8243d4be673f6095d0d5b211
RUST_VERSION        := 1.101.0

mqtt-conformance: ## Build the pinned vibesrc/mqttconformance into bin/mqtt-conformance (needs rustup)
	rustup toolchain install $(RUST_VERSION) --profile minimal --no-self-update
	src=$$(mktemp -d) && trap 'rm -rf "$$src"' EXIT && \
	git -C "$$src" init --quiet && \
	git -C "$$src" fetch --quiet --depth 1 https://github.com/vibesrc/mqttconformance $(MQTTCONFORMANCE_REF) && \
	git -C "$$src" checkout --quiet FETCH_HEAD && \
	cargo +$(RUST_VERSION) build --release --locked --manifest-path "$$src/Cargo.toml" && \
	install -D -m 0755 "$$src/target/release/mqtt-conformance" bin/mqtt-conformance

conformance: ## Run the MQTT conformance suites against a running broker+NATS
	./test/conformance/run.sh

tidy: ## go mod tidy
	go mod tidy

clean:
	rm -f mqtt-nats-broker
	rm -rf dist
