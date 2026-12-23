"""Exercise the packaged daemon twice using the pinned GNU runtime."""
import argparse
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "integrations"))
from demo import HOST, NOTES, PORT, request, search, verify


def check_runtime(pid, binary, lib):
    mapped = set()
    for row in Path(f"/proc/{pid}/maps").read_text().splitlines():
        fields = row.split(maxsplit=5)
        if len(fields) == 6 and fields[5].startswith("/") and "x" in fields[1]:
            mapped.add(Path(fields[5]).resolve())
    required = {binary, lib / "ld-linux-x86-64.so.2", lib / "libc.so.6",
                lib / "libm.so.6", (lib / "libgcc_s.so.1").resolve()}
    if not required <= mapped or any(p != binary and p.parent != lib for p in mapped):
        raise RuntimeError("daemon did not use the expected runtime libraries")


def check_recovery(server, reader):
    for _ in range(150):
        if server.poll() is not None:
            raise RuntimeError("daemon exited during recovery")
        try:
            if request("/health/ready")[0] == 200:
                break
        except OSError:
            pass
        time.sleep(0.1)
    else:
        raise RuntimeError("recovery readiness timed out")
    # Read before any replay so a fresh, empty database cannot satisfy the test.
    for key, command in NOTES.items():
        status, data = search(reader, key)
        if status != 200 or len(data["records"]) != 1:
            raise RuntimeError("missing recovered memory")
        record = data["records"][0]
        if record["id"] != "demo-" + key or record["content"]["command"] != command:
            raise RuntimeError("recovered content mismatch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("sysroot", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    lib = (args.sysroot / "usr/lib64").resolve(strict=True)
    writer, reader = secrets.token_hex(32), secrets.token_hex(32)
    keys = (f"{writer}=demo|subject=seed|allow=memory.write,"
            f"{reader}=demo|subject=search|allow=memory.read")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="release-runtime-") as root:
        env = dict(TMPDIR=root, COGNIVIUM_API_KEYS=keys, COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS="0")
        command = [lib / "ld-linux-x86-64.so.2", "--inhibit-cache", "--library-path", lib,
                   binary, "serve", "--listen", f"{HOST}:{PORT}", "--data-dir", Path(root) / "db"]
        for restart in (False, True):
            with subprocess.Popen(command, env=env) as server:
                try:
                    if restart:
                        check_recovery(server, reader)
                    verify(server, writer, reader)
                    check_runtime(server.pid, binary, lib)
                finally:
                    if server.poll() is None:
                        server.terminate()
                        try:
                            server.wait(timeout=15)
                        except subprocess.TimeoutExpired:
                            server.kill()
                            raise
    print("GNU 2.34 runtime passed with persistence, idempotency and access checks")


if __name__ == "__main__":
    main()
