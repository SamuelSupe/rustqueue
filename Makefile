.PHONY: test check fmt clippy rustfmt-component clippy-component release-bin image image-from-dist operator-release-bin operator-image console-ui-build console-ui-check kodo-replay kodo-gateway-acceptance \
	helm-lint helm-template k8s-acceptance k8s-console-management-acceptance k8s-multi-acceptance up down compat compat-go compat-python \
	fuzz-smoke benchmark benchmark-qualify release-gate

RUST_VERSION := $(shell awk -F'"' '/^channel[[:space:]]*=/ {print $$2; exit}' rust-toolchain.toml)
RUST_IMAGE := rust:$(RUST_VERSION)-bookworm
CARGO_CACHE := rustqueue-cargo-registry
RUSTUP_CACHE := rustqueue-rustup-$(RUST_VERSION)
UI_IMAGE := node:24-bookworm-slim
UI_MODULES := rustqueue-console-node-modules
UI_COREPACK := rustqueue-console-corepack
UI_DOCKER_ARGS ?=
BUILD_VERSION ?=
MAX_STORAGE_FEATURE_LEVEL ?=
RUST_DOCKER_ARGS ?=
RUN := docker run --rm $(RUST_DOCKER_ARGS) -e RUSTUP_TOOLCHAIN=$(RUST_VERSION) -e CARGO_INCREMENTAL=0 \
	-e RUSTQUEUE_BUILD_VERSION=$(BUILD_VERSION) \
	-e RUSTQUEUE_MAX_STORAGE_FEATURE_LEVEL=$(MAX_STORAGE_FEATURE_LEVEL) \
	-e PATH=/usr/local/cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
	-v $(CURDIR):/work -w /work -v $(CARGO_CACHE):/usr/local/cargo/registry \
	-v $(RUSTUP_CACHE):/usr/local/rustup $(RUST_IMAGE)

test:
	$(RUN) cargo test --locked --workspace --features rustqueue-queue/crash-injection

.PHONY: test-io-uring
# Requires Linux/container policy permitting io_uring; never silently skips it.
test-io-uring:
	$(RUN) env RUSTQUEUE_TEST_IO_URING=1 cargo test --locked -p rustqueue-queue --lib payload_reader::
	$(RUN) env RUSTQUEUE_TEST_IO_URING=1 cargo test --locked -p rustqueue-queue --lib io_backend::
	$(RUN) env RUSTQUEUE_TEST_IO_URING=1 cargo test --locked -p rustqueue-queue --features crash-injection --test recovery --test crash_boundaries
	$(RUN) cargo test --locked -p rustqueue-queue --test recovery io_uring_can_be_disabled -- --ignored

check:
	$(RUN) cargo check --locked --workspace --all-features

rustfmt-component:
	$(RUN) rustup component add rustfmt

clippy-component:
	$(RUN) rustup component add clippy

fmt: rustfmt-component
	$(RUN) cargo fmt --all -- --check

clippy: clippy-component
	$(RUN) cargo clippy --locked --workspace --all-targets --all-features -- -D warnings

release-bin:
	$(RUN) rustc --version
	$(RUN) cargo build --locked --release \
		--bin rustqueued --bin rustqueue-discovery --bin rustqueue-proxy --bin rustqueue-bench \
		--bin rustqueuectl --bin rustqueue-console
	mkdir -p .docker-bin
	cp target/release/rustqueued target/release/rustqueue-discovery \
		target/release/rustqueue-proxy target/release/rustqueue-bench \
		target/release/rustqueuectl target/release/rustqueue-console .docker-bin/

console-ui-build:
	docker run --rm $(UI_DOCKER_ARGS) -e CI=true -e HOME=/tmp -e COREPACK_HOME=/tmp/corepack \
		-v $(CURDIR):/work -w /work/console-ui -v $(UI_MODULES):/work/console-ui/node_modules \
		-v $(UI_COREPACK):/tmp/corepack \
		$(UI_IMAGE) sh -lc 'corepack enable && corepack pnpm install --frozen-lockfile && corepack pnpm build'

console-ui-check:
	docker run --rm $(UI_DOCKER_ARGS) -e CI=true -e HOME=/tmp -e COREPACK_HOME=/tmp/corepack \
		-v $(CURDIR):/work -w /work/console-ui -v $(UI_MODULES):/work/console-ui/node_modules \
		-v $(UI_COREPACK):/tmp/corepack \
		$(UI_IMAGE) sh -lc 'corepack enable && corepack pnpm install --frozen-lockfile && corepack pnpm check'

image: release-bin console-ui-build
	docker build -f Dockerfile.runtime -t rustqueue:dev .

image-from-dist: release-bin
	test -f console-ui/dist/index.html
	docker build -f Dockerfile.runtime -t rustqueue:dev .

operator-release-bin:
	$(RUN) cargo build --locked --release --bin rustqueue-operator
	mkdir -p .docker-bin
	cp target/release/rustqueue-operator .docker-bin/

operator-image: operator-release-bin
	docker build -f Dockerfile.operator -t rustqueue-operator:dev .

helm-lint:
	helm lint deploy/helm/rustqueue
	helm lint deploy/helm/rustqueue --set monitoring.serviceMonitor.enabled=true \
		--set monitoring.prometheusRule.enabled=true
	helm lint deploy/helm/rustqueue --set queue.kodoCompatibility.enabled=true \
		--set queue.imagePullPolicy=Never
	! helm template rustqueue deploy/helm/rustqueue \
		--set queue.kodoCompatibility.cleanupEnabled=true
	! helm template rustqueue deploy/helm/rustqueue \
		--set queue.kodoCompatibility.enabled=true \
		--set queue.imagePullPolicy=Never \
		--set queue.publishAckMode=nsq_relaxed
	! grep -rnE 'x-kubernetes-preserve-unknown-fields:[[:space:]]*false' \
		deploy/helm/rustqueue/crds

helm-template:
	helm template rustqueue deploy/helm/rustqueue --namespace rustqueue --include-crds
	# Simulate an upgrade with the pre-0.12 values retained by --reuse-values.
	helm template rustqueue deploy/helm/rustqueue --namespace rustqueue \
		--set queue.clientTls=null,queue.networkPolicy=null,queue.authHttpAddresses=null \
		--set queue.entryCacheBytes=null,queue.scrubBytesPerSecond=null,queue.nodeDeliveryInflightMessages=null \
		--set queue.messageTimeoutMs=null,queue.maxDeliveryAttempts=null,queue.deadLetterSuffix=null,queue.maxConnections=null \
		--set console.enabled=true,console.secureCookie=null \
		--set console.brokerHttpPort=null,console.discoveryHttpPort=null,console.maxBrokerResponseBytes=null \
		--set queue.brokerTuning=null,queue.discovery=null,queue.deadLetterNaming=null
	helm template rustqueue deploy/helm/rustqueue --namespace rustqueue \
		--set monitoring.serviceMonitor.enabled=true \
		--set monitoring.prometheusRule.enabled=true
	helm template rustqueue deploy/helm/rustqueue --namespace rustqueue \
		--set queue.kodoCompatibility.enabled=true \
		--set queue.imagePullPolicy=Never

k8s-acceptance:
	./scripts/acceptance-k8s.sh

k8s-console-management-acceptance:
	./scripts/acceptance-console-management.sh

k8s-multi-acceptance:
	./scripts/acceptance-multi-broker-k8s.sh

up: image
	docker compose up -d --no-build

down:
	docker compose down

compat: image
	./scripts/compat-matrix.sh

compat-go:
	./scripts/compat-go.sh

compat-python:
	./scripts/compat-python.sh

kodo-replay:
	bash ./scripts/kodo-replay.sh

kodo-gateway-acceptance:
	bash ./scripts/acceptance-kodo-gateway.sh

fuzz-smoke:
	./scripts/fuzz-smoke.sh

benchmark:
	./scripts/benchmark-compare.sh

benchmark-qualify:
	./scripts/benchmark-qualify.sh

release-gate:
	./scripts/release-gate.sh
