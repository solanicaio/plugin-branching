IMG ?= ghcr.io/solanicaio/plugin-branching:dev
PLATFORM ?= linux/amd64

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

##@ Build

.PHONY: build-frontend
build-frontend: ## Build the frontend bundle into dist/main.js.
	npm run build

.PHONY: docker-build
docker-build: build-frontend ## Build the plugin image (IMG) for PLATFORM.
	docker buildx build --platform $(PLATFORM) -t $(IMG) .

.PHONY: docker-push
docker-push: build-frontend ## Build and push the plugin image (IMG) for PLATFORM.
	docker buildx build --platform $(PLATFORM) -t $(IMG) --push .

.PHONY: test
test: ## Run backend and frontend tests.
	cd backend && go test ./...
	npm test

CONTROLLER_GEN ?= $(shell go env GOPATH)/bin/controller-gen
$(CONTROLLER_GEN):
	go install sigs.k8s.io/controller-tools/cmd/controller-gen@v0.18.0

.PHONY: generate
generate: $(CONTROLLER_GEN) ## Generate DeepCopy code and the CRDs from backend/api.
	cd backend && $(CONTROLLER_GEN) object:headerFile=../hack/boilerplate.go.txt paths=./api/...
	cd backend && $(CONTROLLER_GEN) crd paths=./api/... output:crd:artifacts:config=../charts/plugin-branching/crds

.PHONY: lint
lint: ## Vet the backend and lint the Helm chart.
	cd backend && go vet ./...
	helm lint charts/plugin-branching

##@ Development on a remote cluster (current kubeconfig context)

DEV_TAG := dev-$(shell date +%s)
DEV_REGISTRY_LOCAL_PORT ?= 5005
DEV_IMAGE_TAR ?= /tmp/plugin-branching-image.tar
CRANE ?= $(shell go env GOPATH)/bin/crane

$(CRANE):
	go install github.com/google/go-containerregistry/cmd/crane@latest

.PHONY: dev-registry
dev-registry: ## Deploy the throwaway in-cluster image registry (dev/registry.yaml).
	kubectl apply -f dev/registry.yaml
	kubectl -n dev-registry rollout status deploy/registry --timeout=120s
	kubectl -n dev-registry rollout status ds/registry-node-proxy --timeout=120s

# Namespace OpenEverest runs in, which the dev targets install the plugin into:
# openeverest-system on fresh installs, everest-system on installs migrated
# from v1.
OPENEVEREST_NAMESPACE ?= openeverest-system

.PHONY: dev-deploy
dev-deploy: build-frontend $(CRANE) ## Build the image, push it to the dev registry and helm upgrade the plugin.
	docker buildx build --platform $(PLATFORM) -t plugin-branching:$(DEV_TAG) --output type=docker,dest=$(DEV_IMAGE_TAR) .
	kubectl -n dev-registry port-forward svc/registry $(DEV_REGISTRY_LOCAL_PORT):5000 >/dev/null & PF=$$!; \
		trap "kill $$PF" EXIT; sleep 3; \
		$(CRANE) push --insecure $(DEV_IMAGE_TAR) localhost:$(DEV_REGISTRY_LOCAL_PORT)/plugin-branching:$(DEV_TAG)
	# Helm installs CRDs from crds/ but never upgrades them.
	kubectl apply --server-side --force-conflicts -f charts/plugin-branching/crds
	helm upgrade --install plugin-branching charts/plugin-branching -n $(OPENEVEREST_NAMESPACE) \
		--set image.repository=localhost:5000/plugin-branching --set image.tag=$(DEV_TAG) --wait

##@ Development on a local k3d cluster

K3D_CLUSTER ?= everest-dev

.PHONY: k3d-deploy
k3d-deploy: build-frontend ## Build the image for this machine, import it into the k3d cluster (K3D_CLUSTER) and helm upgrade the plugin.
	docker build -t plugin-branching:$(DEV_TAG) .
	k3d image import -c $(K3D_CLUSTER) plugin-branching:$(DEV_TAG)
	# Helm installs CRDs from crds/ but never upgrades them.
	kubectl apply --server-side --force-conflicts -f charts/plugin-branching/crds
	helm upgrade --install plugin-branching charts/plugin-branching -n $(OPENEVEREST_NAMESPACE) \
		--set image.repository=plugin-branching --set image.tag=$(DEV_TAG) --set image.pullPolicy=Never --wait
