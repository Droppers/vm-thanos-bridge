#!/usr/bin/env python3
"""Copy Thanos' StoreAPI/InfoAPI/Rules/Targets/Metadata .proto files (pinned version), strip gogoproto
options (Go code-generation hints only; the wire format is unchanged) and point
them at our own Go package. Then run `bin/buf generate` (see hack/gen-thanospb.sh).
"""
import os, re, sys

src_root, dst_root, version = sys.argv[1], sys.argv[2], sys.argv[3]
FILES = ["store/storepb/rpc.proto", "store/storepb/types.proto", "store/labelpb/types.proto",
         "store/storepb/prompb/types.proto", "info/infopb/rpc.proto",
         "rules/rulespb/rpc.proto", "targets/targetspb/rpc.proto", "metadata/metadatapb/rpc.proto"]
# Go package per file: label types and the Prometheus copy types get their own
# packages (identifier clashes and import cycles otherwise).
GO_PKG = {
    "store/storepb/rpc.proto": "github.com/Droppers/vm-thanos-bridge/pkg/thanospb",
    "store/storepb/types.proto": "github.com/Droppers/vm-thanos-bridge/pkg/thanospb",
    "info/infopb/rpc.proto": "github.com/Droppers/vm-thanos-bridge/pkg/thanospb",
    "rules/rulespb/rpc.proto": "github.com/Droppers/vm-thanos-bridge/pkg/thanospb",
    "targets/targetspb/rpc.proto": "github.com/Droppers/vm-thanos-bridge/pkg/thanospb",
    "metadata/metadatapb/rpc.proto": "github.com/Droppers/vm-thanos-bridge/pkg/thanospb",
    "store/labelpb/types.proto": "github.com/Droppers/vm-thanos-bridge/pkg/thanospb/labelpb",
    "store/storepb/prompb/types.proto": "github.com/Droppers/vm-thanos-bridge/pkg/thanospb/promcopypb",
}
# Flat, unique file names (generated Go file names derive from them). Only the proto
# package/message/service names matter on the wire, so renaming files is safe.
DEST = {
    "store/storepb/rpc.proto": "thanos_store_rpc.proto",
    "store/storepb/types.proto": "thanos_store_types.proto",
    "store/labelpb/types.proto": "thanos_label_types.proto",
    "store/storepb/prompb/types.proto": "thanos_prompb_types.proto",
    "info/infopb/rpc.proto": "thanos_info_rpc.proto",
    "rules/rulespb/rpc.proto": "thanos_rules_rpc.proto",
    "targets/targetspb/rpc.proto": "thanos_targets_rpc.proto",
    "metadata/metadatapb/rpc.proto": "thanos_metadata_rpc.proto",
}

def strip_field_options(m):
    inner = m.group(1)
    parts, depth, cur, quoted = [], 0, "", False
    for ch in inner:
        if ch == '"':
            quoted = not quoted  # commas inside string values (e.g. jsontag "x,omitempty")
        if ch == "," and depth == 0 and not quoted:
            parts.append(cur); cur = ""; continue
        if not quoted:
            depth += ch in "([{"; depth -= ch in ")]}"
        cur += ch
    parts.append(cur)
    keep = [p.strip() for p in parts if "gogoproto" not in p]
    return (" [" + ", ".join(keep) + "]") if keep else ""

for f in FILES:
    s = open(os.path.join(src_root, f)).read()
    s = re.sub(r'^import "gogoproto/gogo.proto";\n', "", s, flags=re.M)
    s = re.sub(r'^option \(gogoproto\.[^;]*;\n', "", s, flags=re.M)
    s = re.sub(r'\s*\[([^\[\]]*gogoproto[^\[\]]*)\]', strip_field_options, s)
    s = re.sub(r'^option go_package = [^;]*;\n', "", s, flags=re.M)
    s = re.sub(r'^(package [^;]*;\n)', r'\1\noption go_package = "%s";\n' % GO_PKG[f], s, count=1, flags=re.M)
    for a, b in DEST.items():
        s = s.replace('import "%s";' % a, 'import "%s";' % b)
    if f == "targets/targetspb/rpc.proto":
        # Enum values are package-scoped in proto: TargetHealth.UNKNOWN clashes with
        # AlertState.UNKNOWN (rules) when compiled together. Enums are numbers on the
        # wire, so renaming the value in our copy is safe.
        s, n = re.subn(r'(\n\s*)UNKNOWN(\s*=\s*2;)', r'\1HEALTH_UNKNOWN\2', s)
        assert n == 1, "TargetHealth.UNKNOWN not found"
    changes = "gogoproto options removed" + ("; TargetHealth.UNKNOWN renamed to HEALTH_UNKNOWN" if f == "targets/targetspb/rpc.proto" else "")
    s = f"// Generated from github.com/thanos-io/thanos@{version}/pkg/{f} by hack/gen-thanospb.py ({changes}).\n" + s
    out = os.path.join(dst_root, DEST[f])
    os.makedirs(os.path.dirname(out), exist_ok=True)
    open(out, "w").write(s)
    print("wrote", out)
