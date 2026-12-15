"""Select one artifact from a complete, successful Cargo JSON message stream."""

import json
from pathlib import PurePath
import sys

MAX_LINE_CHARACTERS = 1024 * 1024
KINDS = {
    "binary",
    "example",
    "bin-test",
    "lib-test",
    "integration-test",
    "ffi-libraries",
}


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


def absolute_path(value):
    if not isinstance(value, str) or not value:
        raise ValueError("artifact path is absent")
    if any(ord(char) < 32 or ord(char) == 127 for char in value):
        raise ValueError("artifact path contains control characters")
    path = PurePath(value)
    if not path.is_absolute() or ".." in path.parts:
        raise ValueError("artifact path must be absolute and normalized")
    return str(path)


def select(stream, name, kind, *, detailed=False):
    if kind not in KINDS or not name:
        raise ValueError("unsupported artifact selection")
    selected = None
    selected_identity = None
    selected_details = None
    finished = False
    while True:
        line = stream.readline(MAX_LINE_CHARACTERS + 1)
        if not line:
            break
        if len(line) > MAX_LINE_CHARACTERS:
            raise ValueError("Cargo message exceeds size limit")
        message = json.loads(line, object_pairs_hook=unique_object)
        if not isinstance(message, dict) or finished:
            raise ValueError("invalid Cargo stream order")
        if message.get("reason") == "build-finished":
            if message.get("success") is not True:
                raise ValueError("Cargo build did not succeed")
            finished = True
            continue
        if message.get("reason") != "compiler-artifact":
            continue
        target = message.get("target")
        if not isinstance(target, dict):
            raise ValueError("artifact target is absent")
        if target.get("name") != name:
            continue
        expected_kind = {
            "integration-test": "test",
            "lib-test": "lib",
            "example": "example",
        }.get(kind, "bin")
        kinds = target.get("kind")
        if not isinstance(kinds, list):
            raise ValueError("artifact target kind is absent")
        if kind == "ffi-libraries":
            if not {"cdylib", "staticlib"}.issubset(kinds):
                continue
        elif kind == "lib-test":
            if not {
                "lib",
                "rlib",
                "dylib",
                "cdylib",
                "staticlib",
                "proc-macro",
            }.intersection(kinds):
                continue
        elif kind == "example":
            if kinds != ["example"]:
                continue
        elif expected_kind not in kinds:
            continue
        profile = message.get("profile")
        if not isinstance(profile, dict):
            raise ValueError("artifact profile is absent")
        if profile.get("test") is not (
            kind in {"bin-test", "lib-test", "integration-test"}
        ):
            continue
        files = message.get("filenames")
        if not isinstance(files, list):
            raise ValueError("artifact filenames are absent")
        if kind == "ffi-libraries":
            expected = {f"lib{name}.so", f"lib{name}.a"}
            libraries = [
                absolute_path(path)
                for path in files
                if isinstance(path, str) and PurePath(path).name in expected
            ]
            if (
                len(libraries) != 2
                or {PurePath(path).name for path in libraries} != expected
            ):
                raise ValueError(
                    "FFI artifact must contain both shared and static libraries"
                )
            directories = {str(PurePath(path).parent) for path in libraries}
            if len(directories) != 1:
                raise ValueError("FFI libraries are from different directories")
            candidate = directories.pop()
        else:
            candidate = absolute_path(message.get("executable"))
            if candidate not in files:
                raise ValueError("executable is absent from artifact filenames")
        identity = (message.get("package_id"), message.get("manifest_path"), candidate)
        if not isinstance(identity[0], str) or not identity[0]:
            raise ValueError("artifact package identity is absent")
        absolute_path(identity[1])
        if selected_identity is not None and selected_identity != identity:
            raise ValueError("conflicting Cargo artifacts")
        selected, selected_identity = candidate, identity
        if detailed:
            if kind == "ffi-libraries":
                raise ValueError("executable evidence cannot describe FFI libraries")
            details = {
                "package_id": identity[0],
                "manifest_path": identity[1],
                "executable": candidate,
            }
            for key in ["opt_level", "debug_assertions", "overflow_checks", "test"]:
                details[key] = profile.get(key)
            if details["opt_level"] not in {"0", "1", "2", "3", "s", "z"}:
                raise ValueError("artifact optimization evidence is absent")
            if any(
                type(details[key]) is not bool
                for key in ["debug_assertions", "overflow_checks", "test"]
            ):
                raise ValueError("artifact boolean profile evidence is absent")
            features = message.get("features")
            if (
                not isinstance(features, list)
                or len(features) > 128
                or any(
                    not isinstance(value, str) or not value or len(value) > 128
                    for value in features
                )
            ):
                raise ValueError("artifact feature evidence is absent")
            details["features"] = sorted(features)
            if selected_details is not None and details != selected_details:
                raise ValueError("conflicting Cargo profile evidence")
            selected_details = details
    if not finished or selected is None:
        raise ValueError("complete successful Cargo artifact is absent")
    return selected_details if detailed else selected


def select_product(stream, name, profile, *, kind="binary", allocator=None):
    if profile not in {"dev", "production"}:
        raise ValueError("unsupported product build profile")
    if kind not in {"binary", "example"}:
        raise ValueError("product evidence requires a binary or example")
    details = select(stream, name, kind, detailed=True)
    if allocator is not None:
        expected = {"system": [], "mimalloc": ["musl-mimalloc"]}
        if allocator not in expected or details["features"] != expected[allocator]:
            raise ValueError("artifact features do not match musl allocator build")
    if {"fault-injection", "hdd-benchmark", "fuzzing"}.intersection(details["features"]):
        raise ValueError("service acceptance cannot enable injected test features")
    dev = profile == "dev"
    if (details["opt_level"] != ("0" if dev else "3")
            or details["debug_assertions"] is not dev
            or details["overflow_checks"] is not True):
        raise ValueError("service artifact does not match expected profile settings")
    return details


def main():
    if len(sys.argv) in {4, 5}:
        _, name, kind, profile, *allocator = sys.argv
        details = select_product(sys.stdin, name, profile, kind=kind,
                                 allocator=allocator[0] if allocator else None)
        print(details["executable"])
    elif len(sys.argv) == 3:
        print(select(sys.stdin, sys.argv[1], sys.argv[2]))
    else:
        raise ValueError("expected target name and kind, optionally a profile and musl allocator for executables")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, TypeError, OSError) as error:
        print(
            f"cargo artifact selection failed: {type(error).__name__}", file=sys.stderr
        )
        sys.exit(1)
