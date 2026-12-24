# Clave (/ˈklɑːveɪ/) — KV-Cache-Aware Disruption Controller for Kubernetes AI Inference
# Production targets build only cmd/clave-controller and cmd/clave.
# Real vLLM + Gateway API InferencePool v1 deployment lives under deploy/real-vllm/.
# Scale-across 1,000:1 simulation conformance targets live strictly under test/e2e/.

SHELL := /bin/bash
GO ?= go
DOCKER ?= docker
KIND ?= kind
KUBECTL ?= kubectl
HELM ?= helm

BIN_DIR := bin
E2E_BIN_DIR := bin/e2e

CONTROLLER_IMAGE ?= ghcr.io/clave-io/clave-controller:v0.1.0-alpha.1
E2E_SIM_IMAGE ?= clave/e2e-sim:dev

PROD_BINARIES := clave clave-controller
E2E_SIM_BINARIES := dynamo-router gpu-prefill rdu-decode clave-bench

CLUSTERS := clave-core-gpu clave-metro-rdu-a clave-metro-rdu-b
HUB_CTX := kind-clave-core-gpu
RDU_A_CTX := kind-clave-metro-rdu-a
RDU_B_CTX := kind-clave-metro-rdu-b

.PHONY: all help build vet test clean docker-build helm-template \
        install-crds init-sample-cdb \
        vllm-kind-up vllm-kind-verify vllm-kind-down \
        build-e2e docker-build-e2e e2e-local e2e-clusters-up e2e-clusters-down \
        e2e-shape-links e2e-deploy e2e-observability-up e2e-benchmark

all: vet test build

help: ## Show production build/deploy, real vLLM+InferencePool Kind, and E2E conformance targets
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n\nTargets:\n"} /^[a-zA-Z0-9_-]+:.*?##/ { printf "  \033[36m%-24s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

# ==============================================================================
# Production Build, Test & Packaging Targets
# ==============================================================================

build: ## Build production binaries (bin/clave-controller and bin/clave CLI)
	@mkdir -p $(BIN_DIR)
	@for cmd in $(PROD_BINARIES); do \
		echo "Building $(BIN_DIR)/$$cmd..."; \
		$(GO) build -trimpath -o $(BIN_DIR)/$$cmd ./cmd/$$cmd; \
	done

vet: ## Run go vet static analysis across production and E2E packages
	$(GO) vet ./...

test: ## Run all unit tests (vLLM/LMCache/SGLang parsers, CDB evaluator, Node/Karpenter watcher, webhook)
	$(GO) test -v -race ./api/... ./pkg/... ./cmd/...

docker-build: ## Build minimal production container image (clave-controller + clave CLI only)
	$(DOCKER) build -t $(CONTROLLER_IMAGE) -f Dockerfile .

helm-template: ## Render production Helm chart manifests locally for verification
	@if command -v $(HELM) >/dev/null 2>&1; then \
		$(HELM) template clave ./charts/clave --namespace clave-system; \
	else \
		echo "helm binary not found; inspect charts/clave/ or apply config/crd/clave.io_crds.yaml directly"; \
	fi

install-crds: ## Install CacheDisruptionBudget and NodeDrainOperation CRDs into active kubectl context
	$(KUBECTL) apply -f config/crd/clave.io_crds.yaml

init-sample-cdb: build ## Generate a sample CacheDisruptionBudget manifest for vLLM + LMCache via clave CLI
	$(BIN_DIR)/clave init-cdb \
		--name reasoning-decode-cdb \
		--namespace ai-serving \
		--app-label vllm-decode \
		--driver lmcache-vllm \
		--max-cold-eviction 4Gi

# ==============================================================================
# Real CPU-Mode vLLM + Gateway API InferencePool v1 Kind Lab (deploy/real-vllm/)
# ==============================================================================

vllm-kind-up: docker-build ## Boot Kind cluster with real CPU vLLM (arm64/amd64), Gateway API InferencePool v1, llm-d-router, and Clave
	./deploy/real-vllm/up.sh

vllm-kind-verify: build ## Drive real OpenAI streaming prompts against vLLM, run kubectl drain, and verify Clave holds & progressively drains
	./deploy/real-vllm/verify-live-drain.sh

vllm-kind-down: ## Tear down the real vLLM + InferencePool Kind cluster
	./deploy/real-vllm/down.sh

# ==============================================================================
# Isolated E2E Conformance & Multi-Cluster Scale-Across Testbed (test/e2e/)
# ==============================================================================

build-e2e: build ## Compile isolated E2E conformance simulator binaries under test/e2e/sim/
	@mkdir -p $(E2E_BIN_DIR)
	@for sim in $(E2E_SIM_BINARIES); do \
		echo "Building $(E2E_BIN_DIR)/$$sim..."; \
		$(GO) build -trimpath -o $(E2E_BIN_DIR)/$$sim ./test/e2e/sim/$$sim; \
	done

docker-build-e2e: docker-build ## Build both production controller image and isolated E2E simulator image
	$(DOCKER) build -t $(E2E_SIM_IMAGE) -f Dockerfile.e2e .

e2e-local: build-e2e ## Run E2E conformance suite locally (real clave-controller scraping OpenMetrics from test/e2e/sim)
	./test/e2e/scripts/run-e2e-local.sh

e2e-clusters-up: ## Boot 3 Kind clusters for multi-cluster scale-across E2E testing
	./test/e2e/scripts/clusters-up.sh

e2e-clusters-down: ## Tear down all 3 E2E Kind clusters
	./test/e2e/scripts/clusters-down.sh

e2e-shape-links: ## Apply Linux tc netem (1ms RTT) + tbf (100Mbps) fiber shaping on E2E Kind workers
	./test/e2e/scripts/shape-metro-links.sh apply

e2e-deploy: docker-build-e2e ## Load production + E2E images into Kind and deploy CacheDisruptionBudget E2E stack
	@for cluster in $(CLUSTERS); do \
		$(KIND) load docker-image $(CONTROLLER_IMAGE) --name "$$cluster"; \
		$(KIND) load docker-image $(E2E_SIM_IMAGE) --name "$$cluster"; \
	done
	./test/e2e/scripts/deploy-e2e.sh

e2e-observability-up: ## Deploy Prometheus (:19090) + Grafana (:13000) for E2E visualization
	./test/e2e/scripts/deploy-observability.sh

e2e-benchmark: build-e2e ## Run Trial A (naive drain) vs Trial B (CacheDisruptionBudget drain) across Kind clusters
	@RDU_B_IP=$$($(DOCKER) inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' clave-metro-rdu-b-worker); \
	mkdir -p artifacts; \
	$(E2E_BIN_DIR)/clave-bench \
		--environment "3-Cluster Kind E2E (Production clave-controller + OpenMetrics lmcache-vllm driver)" \
		--router-url http://127.0.0.1:18080 \
		--primary-rdu-url http://127.0.0.1:18091 \
		--standby-rdu-url http://127.0.0.1:18092 \
		--standby-internal-url "http://$${RDU_B_IP}:30092" \
		--webhook-admin-url http://127.0.0.1:18082 \
		--sessions 12 \
		--trial-duration 20s \
		--chaos-at 2500ms \
		--trickle-mbps 40 \
		--think-ms 900 \
		--slo-ttft-ms 500 \
		--report-md artifacts/BENCHMARK_REPORT.md \
		--report-json artifacts/benchmark-results.json

clean: ## Remove compiled binaries
	rm -rf $(BIN_DIR)
