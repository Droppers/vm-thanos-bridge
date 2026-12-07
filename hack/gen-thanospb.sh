#!/usr/bin/env bash
# Regenerate pkg/thanospb from a pinned Thanos version's .proto files.
set -euo pipefail
cd "$(dirname "$0")/.."
VERSION=${THANOS_VERSION:-v0.42.5}
SRC=$(go list -m -f '{{.Dir}}' "github.com/thanos-io/thanos@$VERSION" 2>/dev/null || true)
if [ -z "$SRC" ]; then
  go mod download "github.com/thanos-io/thanos@$VERSION"
  SRC=$(go env GOMODCACHE)/github.com/thanos-io/thanos@$VERSION
fi
rm -rf proto pkg/thanospb && mkdir -p proto pkg/thanospb
python3 hack/gen-thanospb.py "$SRC/pkg" proto "$VERSION"
cat > proto/buf.yaml <<'Y'
version: v2
Y
cat > buf.gen.yaml <<'Y'
version: v2
plugins:
  - local: bin/protoc-gen-go
    out: .
    opt: module=github.com/Droppers/vm-thanos-bridge
  - local: bin/protoc-gen-go-grpc
    out: .
    opt: module=github.com/Droppers/vm-thanos-bridge
Y
bin/buf generate proto
