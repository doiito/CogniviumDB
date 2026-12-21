#!/usr/bin/env python3
"""Fail when an HTTP business handler lacks an authorization extractor."""

from pathlib import Path
from contextlib import redirect_stderr
from io import StringIO
import re
import sys


API_ROOT = Path("src/api.rs")
SOURCES = [API_ROOT, *sorted(Path("src/api").rglob("*.rs"))]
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
    "ResourcePointRead",
    "ObservationPointRead",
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
    "QueryPageExecute",
    "GrpcQueryPageExecute",
    "GrpcSqlExecute",
    "RetrievalExecute",
    "IndexRead",
    "IndexManage",
    "AuditRead",
    "DeletionGovern",
    "ReplicationRead",
    "RetentionRead",
    "RetentionManage",
    "RetentionManageWrite",
    "SecurityPolicyManage",
}


def fail(message: str) -> None:
    print(f"architecture violation: {message}", file=sys.stderr)
    raise SystemExit(1)


def check_signature(handler: str, signature: str) -> None:
    declared = [
        extractor for extractor in ACTION_EXTRACTORS
        for _ in re.finditer(rf"\b{re.escape(extractor)}\b", signature)
    ]
    if len(declared) != 1:
        fail(
            f"registered handler {handler} must declare exactly one action extractor; "
            f"found {sorted(declared)}"
        )
    body = re.search(r"\b(?:Json\s*<|Body\b)", signature)
    if body is not None and signature.find(declared[0]) > body.start():
        fail(f"handler {handler} authorizes after its body extractor")


# Permission-gate rejection controls use signatures only, without modifying
# any checked source or starting a service. Raw Body must obey the same order.
for rejected in [
    "body: Body",
    "body: Body, auth: RetentionManageWrite",
    "body: Json<RequestDto>, auth: RetentionManageWrite",
    "auth: RetentionManageWrite, other: RetentionManage, body: Body",
    "auth: RetentionManageWrite, duplicate: RetentionManageWrite, body: Body",
]:
    try:
        with redirect_stderr(StringIO()):
            check_signature("rejection_control", rejected)
    except SystemExit as error:
        if error.code != 1:
            raise
    else:
        fail("authorization signature rejection control was accepted")
check_signature("positive_raw", "auth: RetentionManageWrite, body: Body")
check_signature("positive_json", "auth: RetentionManage, body: Json<RequestDto>")


if len(SOURCES) == 1:
    fail("cannot locate modular HTTP API sources")
sources = {path: path.read_text(encoding="utf-8") for path in SOURCES}
source = "\n".join(sources.values())
main_source = sources[API_ROOT]
router_start = main_source.find("pub fn router_with_authorizer")
router_end = main_source.find("\nasync fn protocol_version", router_start)
if router_start < 0 or router_end < 0:
    fail("cannot locate the HTTP router declaration")
router = main_source[router_start:router_end]
router += "\n".join(
    module_source
    for path, module_source in sources.items()
    if path != API_ROOT and "fn routes()" in module_source
)
handlers = set(
    re.findall(
        r"\b(?:get|post|delete)\((?:[a-zA-Z0-9_]+::)*([a-zA-Z0-9_]+)\)",
        router,
    )
)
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
    check_signature(handler, signature)

if "state.keys.tenant" in source or ".tenant(&headers)" in source:
    fail("legacy per-handler bearer parsing bypasses the authorization SPI")

print(
    "API AUTHORIZATION PASS: "
    f"{len(handlers) - len(PUBLIC_HANDLERS)} protected handlers declare one pre-body action"
)
