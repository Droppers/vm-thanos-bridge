IMAGE    ?= vm-thanos-bridge
TAG      ?= dev
REGISTRY ?=
VERSION  ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS  := -s -w -X main.version=$(VERSION)

.PHONY: test bench build linux image push dist proto-tools proto proto-check shardcheck smoke e2e e2e-histograms
test:
	go test ./...

# Hot paths of block building: chunk encoding, native export decoding, the build pipeline.
bench:
	go test -run '^$$' -bench . -benchmem ./pkg/xorchunk ./pkg/vm ./pkg/blockbuilder

build:
	go build -ldflags='-X main.version=$(VERSION)' -o bin/vm-thanos-bridge ./cmd/vm-thanos-bridge
	go build -o bin/loadgen ./cmd/loadgen
	go build -o bin/histgen ./hack/histgen

linux:
	for a in amd64 arm64; do CGO_ENABLED=0 GOOS=linux GOARCH=$$a go build -trimpath -ldflags='$(LDFLAGS)' -o bin/vm-thanos-bridge-linux-$$a ./cmd/vm-thanos-bridge; done

# Image for the host architecture (binaries are cross-compiled on the host, see Dockerfile).
image: linux
	docker buildx build --load -t $(IMAGE):$(TAG) .

# Multi-arch image: make push REGISTRY=ghcr.io/<you> TAG=x
push: linux
	@test -n "$(REGISTRY)" || (echo "set REGISTRY" && exit 1)
	docker buildx build --platform linux/amd64,linux/arm64 -t $(REGISTRY)/$(IMAGE):$(TAG) --push .

# Release archives (linux/darwin, amd64/arm64) with LICENSE, NOTICE and README, plus checksums.
dist:
	rm -rf dist && mkdir -p dist
	for os in linux darwin; do for a in amd64 arm64; do \
	  d=vm-thanos-bridge-$(VERSION)-$$os-$$a; mkdir -p dist/$$d && \
	  CGO_ENABLED=0 GOOS=$$os GOARCH=$$a go build -trimpath -ldflags='$(LDFLAGS)' -o dist/$$d/vm-thanos-bridge ./cmd/vm-thanos-bridge && \
	  cp LICENSE NOTICE README.md dist/$$d/ && tar -C dist -czf dist/$$d.tar.gz $$d && rm -rf dist/$$d || exit 1; \
	done; done
	cd dist && shasum -a 256 *.tar.gz > checksums.txt

# Code generators for make proto, pinned so the generated code is reproducible (make proto-check).
# Generated code keeps working with newer protobuf and gRPC runtimes, so these only need bumping
# when regenerating anyway.
BUF_VERSION                ?= v1.76.0
PROTOC_GEN_GO_VERSION      ?= v1.36.12
PROTOC_GEN_GO_GRPC_VERSION ?= v1.6.2

proto-tools:
	GOBIN=$(CURDIR)/bin go install github.com/bufbuild/buf/cmd/buf@$(BUF_VERSION)
	GOBIN=$(CURDIR)/bin go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	GOBIN=$(CURDIR)/bin go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)

# Regenerate pkg/thanospb from the pinned Thanos version's .proto files (see hack/gen-thanospb.sh).
proto: proto-tools
	./hack/gen-thanospb.sh

# Fail if the committed generated code differs from what make proto produces (CI).
proto-check: proto
	@changes=$$(git status --porcelain -- proto pkg/thanospb buf.gen.yaml); \
	if [ -n "$$changes" ]; then \
	  echo "$$changes"; git --no-pager diff --stat -- proto pkg/thanospb buf.gen.yaml; \
	  echo "The generated code differs from what make proto produces: run make proto and commit the result."; \
	  exit 1; \
	fi; echo "Generated code is up to date."

# Cross-check the shard hash against Thanos' implementation (separate module, imports Thanos).
shardcheck:
	cd hack/shardcheck && GOFLAGS=-mod=mod go run -tags slicelabels .

# Quick query and shipping check (needs Docker, thanos, curl, jq and Python 3).
smoke: build
	bash test/e2e-smoke.sh

# Full Thanos lifecycle with bridge-built blocks (needs docker): compaction, downsampling, bucket verify.
e2e: build
	bash test/e2e-compaction.sh

# Native histograms rebuilt from vmrange buckets vs a reference Prometheus, through compaction and
# downsampling. Needs local binaries: VM_BIN, THANOS_BIN, PROMETHEUS_BIN (see docs/native-histograms.md).
e2e-histograms: build
	bash test/e2e-native-histograms.sh
