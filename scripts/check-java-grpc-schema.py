#!/usr/bin/env python3
from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path
from typing import Any


def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    output: dict[str, Any] = {}
    for key, value in pairs:
        if key in output:
            raise SystemExit(f"duplicate Java gRPC schema key: {key}")
        output[key] = value
    return output


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    lock_path = root / "sdk/java/grpc-schema.json"
    lock = json.loads(lock_path.read_text("utf-8"), object_pairs_hook=unique_object)
    if not isinstance(lock, dict) or set(lock) != {
        "schema_version", "proto", "sha256", "method", "golden"
    }:
        raise SystemExit("Java gRPC schema lock has an invalid shape")
    if lock["schema_version"] != 1 or lock["proto"] != "proto/cognivium/query/v1/query.proto":
        raise SystemExit("Java gRPC schema lock identity is unsupported")
    digest = hashlib.sha256((root / lock["proto"]).read_bytes()).hexdigest()
    if digest != lock["sha256"]:
        raise SystemExit("Java gRPC canonical proto digest drifted")
    if lock["method"] != "/cognivium.query.v1.QueryService/StreamPages":
        raise SystemExit("Java gRPC method path drifted")
    golden = lock["golden"]
    expected = {
        "query_json_utf8", "page_rows", "execution", "request_hex",
        "page_json_utf8", "response_hex",
    }
    if not isinstance(golden, dict) or set(golden) != expected:
        raise SystemExit("Java gRPC golden lock has an invalid shape")
    if type(golden["page_rows"]) is not int or type(golden["execution"]) is not int:
        raise SystemExit("Java gRPC golden integers are invalid")
    sys.path.insert(0, str(root / "sdk/python/src"))
    try:
        from cognivium.query.v1 import query_pb2
    except Exception as error:
        raise SystemExit("committed Python protobuf runtime is unavailable") from error
    request = query_pb2.StreamPagesRequest(
        query_json=golden["query_json_utf8"].encode("utf-8"),
        page_rows=golden["page_rows"],
        execution=golden["execution"],
    )
    response = query_pb2.QueryPage(page_json=golden["page_json_utf8"].encode("utf-8"))
    if request.SerializeToString(deterministic=True).hex() != golden["request_hex"]:
        raise SystemExit("Java gRPC request golden drifted from generated protobuf")
    if response.SerializeToString(deterministic=True).hex() != golden["response_hex"]:
        raise SystemExit("Java gRPC response golden drifted from generated protobuf")
    source = (root / "sdk/java/src/main/java/io/cogniviumdb/GrpcCodec.java")
    if source.exists():
        text = source.read_text("utf-8")
        for value in (lock["sha256"], lock["method"]):
            if text.count(value) != 1:
                raise SystemExit("Java gRPC codec binding is missing or ambiguous")
    print("JAVA GRPC SCHEMA PASS: canonical proto digest and generated golden vectors")


if __name__ == "__main__":
    main()
