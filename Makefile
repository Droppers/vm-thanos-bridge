IMAGE    ?= vm-thanos-bridge
TAG      ?= dev
REGISTRY ?=

.PHONY: test build linux image push proto shardcheck smoke e2e
test:
	go test ./...

build:
	go build -o bin/vm-thanos-bridge ./cmd/vm-thanos-bridge
	go build -o bin/loadgen ./cmd/loadgen

linux:
	for a in amd64 arm64; do CGO_ENABLED=0 GOOS=linux GOARCH=$$a go build -trimpath -ldflags='-s -w' -o bin/vm-thanos-bridge-linux-$$a ./cmd/vm-thanos-bridge; done

# Image for the host architecture (binaries are cross-compiled on the host, see Dockerfile).
image: linux
	docker buildx build --load -t $(IMAGE):$(TAG) .

# Multi-arch image: make push REGISTRY=ghcr.io/<you> TAG=x
push: linux
	@test -n "$(REGISTRY)" || (echo "set REGISTRY" && exit 1)
	docker buildx build --platform linux/amd64,linux/arm64 -t $(REGISTRY)/$(IMAGE):$(TAG) --push .

# Regenerate pkg/thanospb from Thanos' .proto files (needs bin/buf, bin/protoc-gen-go, bin/protoc-gen-go-grpc):
#   GOBIN=$PWD/bin go install github.com/bufbuild/buf/cmd/buf@latest google.golang.org/protobuf/cmd/protoc-gen-go@latest google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
proto:
	./hack/gen-thanospb.sh

# Cross-check the shard hash against Thanos' implementation (separate module, imports Thanos).
shardcheck:
	cd hack/shardcheck && GOFLAGS=-mod=mod go run -tags slicelabels .

# Quick query and shipping check (needs Docker, thanos, curl, jq and Python 3).
smoke: build
	bash test/e2e-smoke.sh

# Full Thanos lifecycle with bridge-built blocks (needs docker): compaction, downsampling, bucket verify.
e2e: build
	bash test/e2e-compaction.sh
