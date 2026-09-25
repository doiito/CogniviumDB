from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from typing import Any, TypeVar, cast

from .errors import ProtocolError
from .models import (
    ArtifactEvidenceRef,
    Claim,
    ContradictionEvidenceLink,
    ContradictionRelation,
    ContradictionResolution,
    ContradictionResolver,
    Evidence,
    EvidenceBundle,
    RankedFact,
    RetrievalTrace,
    TypedValue,
    TypedValueKind,
)

EnumValue = TypeVar("EnumValue", bound=str)
MAX_U64 = (1 << 64) - 1


def parse_evidence_bundle(value: Any) -> EvidenceBundle:
    root = _object(value, "retrieval response")
    return EvidenceBundle(
        snapshot_seq=_uint(root, "snapshot_seq", "retrieval response"),
        valid_time=_integer(root, "valid_time", "retrieval response"),
        facts=tuple(
            _parse_fact(item, f"facts[{index}]")
            for index, item in enumerate(_array(root, "facts", "retrieval response"))
        ),
        evidence=tuple(
            _parse_evidence(item, f"evidence[{index}]")
            for index, item in enumerate(_array(root, "evidence", "retrieval response"))
        ),
        conflicts=_string_tuple(root, "conflicts", "retrieval response"),
        conflict_relations=tuple(
            _parse_relation(item, f"conflict_relations[{index}]")
            for index, item in enumerate(_array(root, "conflict_relations", "retrieval response"))
        ),
        missing_evidence=_string_tuple(root, "missing_evidence", "retrieval response"),
        truncated=_boolean(root, "truncated", "retrieval response"),
        degradation=_string_tuple(root, "degradation", "retrieval response"),
        trace=_parse_trace(_required(root, "trace", "retrieval response"), "trace"),
        raw=dict(root),
    )


def _parse_fact(value: Any, path: str) -> RankedFact:
    item = _object(value, path)
    return RankedFact(
        claim=_parse_claim(_required(item, "claim", path), f"{path}.claim"),
        score=_finite(item, "score", path),
        channels=_string_tuple(item, "channels", path),
    )


def _parse_claim(value: Any, path: str) -> Claim:
    item = _object(value, path)
    attributes = _object(_required(item, "attributes", path), f"{path}.attributes")
    return Claim(
        id=_string(item, "id", path),
        tenant_id=_string(item, "tenant_id", path),
        subject=_string(item, "subject", path),
        predicate=_string(item, "predicate", path),
        object=_parse_typed_value(_required(item, "object", path), f"{path}.object"),
        status=_enum(
            item,
            "status",
            path,
            ("proposed", "verified", "contested", "rejected", "superseded", "expired"),
        ),
        valid_from=_integer(item, "valid_from", path),
        valid_to=_nullable_integer(item, "valid_to", path),
        system_from=_uint(item, "system_from", path),
        system_to=_nullable_uint(item, "system_to", path),
        evidence_ids=_string_tuple(item, "evidence_ids", path),
        confidence=_finite(item, "confidence", path),
        text=_string(item, "text", path, allow_empty=True),
        embedding=_finite_tuple(item, "embedding", path),
        observation_id=_string(item, "observation_id", path),
        attributes=dict(attributes),
        superseded_by=_nullable_string(item, "superseded_by", path),
    )


def _parse_typed_value(value: Any, path: str) -> TypedValue:
    item = _object(value, path)
    kind = _enum(
        item,
        "type",
        path,
        ("string", "integer", "float", "boolean", "resource", "json"),
    )
    payload = _required(item, "value", path)
    if kind in ("string", "resource"):
        parsed: Any = _string_value(payload, f"{path}.value", allow_empty=True)
    elif kind == "integer":
        parsed = _integer_value(payload, f"{path}.value")
    elif kind == "float":
        parsed = _finite_value(payload, f"{path}.value")
    elif kind == "boolean":
        if not isinstance(payload, bool):
            raise _invalid(f"{path}.value must be a boolean")
        parsed = payload
    else:
        parsed = payload
    return TypedValue(type=cast(TypedValueKind, kind), value=parsed)


def _parse_evidence(value: Any, path: str) -> Evidence:
    item = _object(value, path)
    artifact = item.get("artifact_ref")
    return Evidence(
        id=_string(item, "id", path),
        tenant_id=_string(item, "tenant_id", path),
        artifact_uri=_string(item, "artifact_uri", path),
        content_hash=_string(item, "content_hash", path),
        locator=_string(item, "locator", path, allow_empty=True),
        trust=_finite(item, "trust", path),
        commit_seq=_uint(item, "commit_seq", path),
        artifact_ref=None
        if artifact is None
        else _parse_artifact_ref(artifact, f"{path}.artifact_ref"),
    )


def _parse_artifact_ref(value: Any, path: str) -> ArtifactEvidenceRef:
    item = _object(value, path)
    return ArtifactEvidenceRef(
        artifact_id=_string(item, "artifact_id", path),
        artifact_version=_uint(item, "artifact_version", path),
        artifact_system_from=_uint(item, "artifact_system_from", path),
    )


def _parse_relation(value: Any, path: str) -> ContradictionRelation:
    item = _object(value, path)
    resolution = item.get("resolution")
    return ContradictionRelation(
        id=_string(item, "id", path),
        tenant_id=_string(item, "tenant_id", path),
        left_claim_id=_string(item, "left_claim_id", path),
        right_claim_id=_string(item, "right_claim_id", path),
        status=_enum(item, "status", path, ("open", "resolved")),
        evidence_links=tuple(
            _parse_link(link, f"{path}.evidence_links[{index}]")
            for index, link in enumerate(_array(item, "evidence_links", path))
        ),
        reason_code=_string(item, "reason_code", path),
        reason=_string(item, "reason", path),
        created_commit_seq=_uint(item, "created_commit_seq", path),
        opened_commit_seq=_uint(item, "opened_commit_seq", path),
        system_from=_uint(item, "system_from", path),
        system_to=_nullable_uint(item, "system_to", path),
        resolution=None
        if resolution is None
        else _parse_resolution(resolution, f"{path}.resolution"),
        resolved_commit_seq=_nullable_uint(item, "resolved_commit_seq", path),
    )


def _parse_link(value: Any, path: str) -> ContradictionEvidenceLink:
    item = _object(value, path)
    return ContradictionEvidenceLink(
        claim_id=_string(item, "claim_id", path),
        evidence_id=_string(item, "evidence_id", path),
        polarity=_enum(item, "polarity", path, ("support", "refute")),
    )


def _parse_resolution(value: Any, path: str) -> ContradictionResolution:
    item = _object(value, path)
    return ContradictionResolution(
        kind=_enum(
            item,
            "kind",
            path,
            ("dominant_claim", "context_dependent", "false_positive"),
        ),
        dominant_claim_id=_nullable_string(item, "dominant_claim_id", path),
        resolver=_parse_resolver(_required(item, "resolver", path), f"{path}.resolver"),
        reason_code=_string(item, "reason_code", path),
        reason=_string(item, "reason", path),
    )


def _parse_resolver(value: Any, path: str) -> ContradictionResolver:
    item = _object(value, path)
    return ContradictionResolver(
        kind=_enum(item, "kind", path, ("reviewer", "policy")),
        id=_string(item, "id", path),
        version=_nullable_string(item, "version", path),
    )


def _parse_trace(value: Any, path: str) -> RetrievalTrace:
    item = _object(value, path)
    return RetrievalTrace(
        trace_id=_string(item, "trace_id", path),
        snapshot_seq=_uint(item, "snapshot_seq", path),
        text_candidates=_uint(item, "text_candidates", path),
        vector_candidates=_uint(item, "vector_candidates", path),
        sparse_candidates=_uint(item, "sparse_candidates", path),
        expanded_candidates=_uint(item, "expanded_candidates", path),
        filtered_candidates=_uint(item, "filtered_candidates", path),
        elapsed_micros=_uint(item, "elapsed_micros", path),
        text_index_generation=_uint(item, "text_index_generation", path),
        vector_index_generation=_uint(item, "vector_index_generation", path),
        sparse_index_generation=_nullable_uint(item, "sparse_index_generation", path),
        sparse_index_watermark=_nullable_uint(item, "sparse_index_watermark", path),
        graph_index_generation=_uint(item, "graph_index_generation", path),
        graph_access_operator=_nullable_string(item, "graph_access_operator", path),
        graph_adjacency_visits=_nullable_uint(item, "graph_adjacency_visits", path),
        index_degradation_reason=_nullable_string(item, "index_degradation_reason", path),
    )


def _required(value: Mapping[str, Any], name: str, path: str) -> Any:
    if name not in value:
        raise _invalid(f"{path}.{name} is required")
    return value[name]


def _object(value: Any, path: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping) or any(not isinstance(key, str) for key in value):
        raise _invalid(f"{path} must be an object")
    return cast(Mapping[str, Any], value)


def _array(value: Mapping[str, Any], name: str, path: str) -> Sequence[Any]:
    result = _required(value, name, path)
    if not isinstance(result, Sequence) or isinstance(result, (str, bytes, bytearray)):
        raise _invalid(f"{path}.{name} must be an array")
    return result


def _string(value: Mapping[str, Any], name: str, path: str, *, allow_empty: bool = False) -> str:
    return _string_value(_required(value, name, path), f"{path}.{name}", allow_empty)


def _string_value(value: Any, path: str, allow_empty: bool = False) -> str:
    if not isinstance(value, str) or (not allow_empty and not value):
        raise _invalid(f"{path} must be {'a' if allow_empty else 'a non-empty'} string")
    return value


def _nullable_string(value: Mapping[str, Any], name: str, path: str) -> str | None:
    result = _required(value, name, path)
    return None if result is None else _string_value(result, f"{path}.{name}")


def _integer(value: Mapping[str, Any], name: str, path: str) -> int:
    return _integer_value(_required(value, name, path), f"{path}.{name}")


def _integer_value(value: Any, path: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise _invalid(f"{path} must be an integer")
    return int(value)


def _uint(value: Mapping[str, Any], name: str, path: str) -> int:
    result = _integer(value, name, path)
    if not 0 <= result <= MAX_U64:
        raise _invalid(f"{path}.{name} must be a u64")
    return result


def _nullable_integer(value: Mapping[str, Any], name: str, path: str) -> int | None:
    result = _required(value, name, path)
    return None if result is None else _integer_value(result, f"{path}.{name}")


def _nullable_uint(value: Mapping[str, Any], name: str, path: str) -> int | None:
    result = _required(value, name, path)
    if result is None:
        return None
    parsed = _integer_value(result, f"{path}.{name}")
    if not 0 <= parsed <= MAX_U64:
        raise _invalid(f"{path}.{name} must be a u64")
    return parsed


def _finite(value: Mapping[str, Any], name: str, path: str) -> float:
    return _finite_value(_required(value, name, path), f"{path}.{name}")


def _finite_value(value: Any, path: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise _invalid(f"{path} must be a finite number")
    parsed = float(value)
    if not math.isfinite(parsed):
        raise _invalid(f"{path} must be a finite number")
    return parsed


def _finite_tuple(value: Mapping[str, Any], name: str, path: str) -> tuple[float, ...]:
    return tuple(
        _finite_value(item, f"{path}.{name}[{index}]")
        for index, item in enumerate(_array(value, name, path))
    )


def _string_tuple(value: Mapping[str, Any], name: str, path: str) -> tuple[str, ...]:
    return tuple(
        _string_value(item, f"{path}.{name}[{index}]")
        for index, item in enumerate(_array(value, name, path))
    )


def _boolean(value: Mapping[str, Any], name: str, path: str) -> bool:
    result = _required(value, name, path)
    if not isinstance(result, bool):
        raise _invalid(f"{path}.{name} must be a boolean")
    return result


def _enum(
    value: Mapping[str, Any],
    name: str,
    path: str,
    allowed: tuple[EnumValue, ...],
) -> EnumValue:
    result = _string(value, name, path)
    if result not in allowed:
        raise _invalid(f"{path}.{name} has an unsupported value")
    return cast(EnumValue, result)


def _invalid(message: str) -> ProtocolError:
    return ProtocolError(f"invalid GraphRAG response: {message}")
