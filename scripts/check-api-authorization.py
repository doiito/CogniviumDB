#!/usr/bin/env python3
"""Fail when an HTTP business handler lacks an authorization extractor."""

from pathlib import Path
import re
import sys


SOURCE = Path("src/api.rs")
PUBLIC_HANDLERS = {"live", "ready"}
ACTION_EXTRACTORS = {
    "MetricsRead",
    "KnowledgeRead",
    "KnowledgeWrite",
    "KnowledgeManage",
    "SchemaRead",
    "SchemaManage",
    "SemanticRead",
    "SemanticWrite",
    "ResourceRead",
    "ResourceWrite",
    "ResourceManage",
    "MemoryRead",
    "MemoryWrite",
    "MemoryManage",
    "ProvenanceRead",
    "ProvenanceWrite",
    "ReceiptRead",
    "ReceiptWrite",
    "EventRead",
    "EventAck",
    "QueryExecute",
    "RetrievalExecute",
    "IndexRead",
    "IndexManage",
    "AuditRead",
    "DeletionGovern",
}


def fail(message: str) -> None:
    print(f"architecture violation: {message}", file=sys.stderr)
    raise SystemExit(1)


source = SOURCE.read_text(encoding="utf-8")
router_start = source.find("pub fn router_with_authorizer")
router_end = source.find("\nasync fn protocol_version", router_start)
if router_start < 0 or router_end < 0:
    fail("cannot locate the HTTP router declaration")
router = source[router_start:router_end]
handlers = set(re.findall(r"\b(?:get|post|delete)\(([a-zA-Z0-9_]+)\)", router))
if not handlers or not PUBLIC_HANDLERS.issubset(handlers):
    fail("cannot enumerate registered HTTP handlers")

for handler in sorted(handlers - PUBLIC_HANDLERS):
    signature_match = re.search(
        rf"async\s+fn\s+{re.escape(handler)}\s*\((.*?)\)\s*->",
        source,
        flags=re.DOTALL,
    )
    if signature_match is None:
        fail(f"cannot locate signature for registered handler {handler}")
    signature = signature_match.group(1)
    declared = [
        extractor
        for extractor in ACTION_EXTRACTORS
        if re.search(rf"\b{re.escape(extractor)}\b", signature)
    ]
    if len(declared) != 1:
        fail(
            f"registered handler {handler} must declare exactly one action extractor; "
            f"found {sorted(declared)}"
        )
    body_offset = signature.find("Json<")
    action_offset = signature.find(declared[0])
    if body_offset >= 0 and action_offset > body_offset:
        fail(f"handler {handler} authorizes after its body extractor")

if "state.keys.tenant" in source or ".tenant(&headers)" in source:
    fail("legacy per-handler bearer parsing bypasses the authorization SPI")

print(
    "API AUTHORIZATION PASS: "
    f"{len(handlers) - len(PUBLIC_HANDLERS)} protected handlers declare one pre-body action"
)
