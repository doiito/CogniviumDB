"""Inspect the direct ELF ABI of a GNU Linux release without executing it."""

import hashlib
import os
from pathlib import Path
import re
import stat
import struct
import subprocess
import tempfile


ARCHITECTURES = {
    "x86-64": (62, "/lib64/ld-linux-x86-64.so.2"),
    "arm64": (183, "/lib/ld-linux-aarch64.so.1"),
}
CORE_LIBRARIES = {
    "libc.so.6", "libm.so.6", "libgcc_s.so.1", "libdl.so.2",
    "libpthread.so.0", "librt.so.1",
}
MAX_ELF = 1024 * 1024 * 1024
MAX_REPORT = 1024 * 1024


def version(value):
    if not re.fullmatch(r"[0-9]+(?:\.[0-9]+){1,2}", value):
        raise ValueError("invalid numeric ABI version: " + value)
    parts = tuple(map(int, value.split(".")))
    return parts + (0,) * (3 - len(parts))


def identity(info):
    return (info.st_dev, info.st_ino, info.st_size,
            info.st_mtime_ns, info.st_ctime_ns)


def readelf(fd):
    # Bound captured diagnostics; use an inherited descriptor so replacement of
    # the pathname cannot make the inspector and digest read different files.
    with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
        result = subprocess.run(
            ["readelf", "-W", "-l", "-d", "-V", f"/proc/self/fd/{fd}"],
            pass_fds=(fd,), stdout=output, stderr=errors,
            env={**os.environ, "LC_ALL": "C"}, timeout=30, check=False,
        )
        if result.returncode:
            raise ValueError("readelf could not inspect the ELF")
        if output.tell() > MAX_REPORT or errors.tell() > MAX_REPORT:
            raise ValueError("ELF inspection exceeds the report limit")
        output.seek(0)
        return output.read().decode("utf-8", errors="strict")


def inspect(binary, expected_arch, max_glibc):
    if expected_arch not in ARCHITECTURES:
        raise ValueError("unsupported release architecture")
    ceiling = version(max_glibc)
    if ceiling[0] != 2:
        raise ValueError("GNU release baseline must name glibc 2.x")
    machine, interpreter = ARCHITECTURES[expected_arch]
    path = Path(binary)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode) or not 64 <= before.st_size <= MAX_ELF:
            raise ValueError("release input must be a bounded regular ELF file")
        header = os.pread(fd, 64, 0)
        if header[:7] != b"\x7fELF\x02\x01\x01":
            raise ValueError("release must be a little-endian ELF64 file")
        elf_type, elf_machine = struct.unpack_from("<HH", header, 16)
        if elf_machine != machine:
            raise ValueError("ELF architecture does not match the release")
        if elf_type not in (2, 3):
            raise ValueError("release input is not an executable ELF")
        text = readelf(fd)
        interpreters = re.findall(r"Requesting program interpreter:\s*([^\]\r\n]+)", text)
        if interpreters != [interpreter]:
            raise ValueError("missing or unexpected GNU ELF interpreter")
        if re.search(r"\((?:RPATH|RUNPATH)\)", text):
            raise ValueError("release contains an unexpected runtime search path")
        needed = re.findall(r"\(NEEDED\).*Shared library: \[([^\]\r\n]+)\]", text)
        allowed = CORE_LIBRARIES | {Path(interpreter).name}
        if "libc.so.6" not in needed or set(needed) - allowed:
            raise ValueError("release has missing or unexpected dynamic dependencies")
        if text.count("Version needs section ") != 1:
            raise ValueError("missing or ambiguous ELF version requirements")
        needs_text = text.split("Version needs section ", 1)[1]
        needs_text = re.split(r"(?m)^Version (?:definition|symbols) section ", needs_text)[0]
        required = sorted(set(re.findall(r"Name:\s+(\S+)\s+Flags:", needs_text)))
        glibc = []
        for requirement in required:
            # Inspect every version requirement, including ones attached to
            # weak undefined symbols. A newer version can prevent loading.
            if requirement.startswith("GLIBC_"):
                number = requirement.removeprefix("GLIBC_")
                if number == "PRIVATE" or version(number) > ceiling:
                    raise ValueError(f"{requirement} exceeds GLIBC_{max_glibc}")
                glibc.append(number)
            elif not re.fullmatch(r"GCC_[0-9]+(?:\.[0-9]+){1,2}", requirement):
                raise ValueError("unexpected ELF version namespace: " + requirement)
        if not glibc:
            raise ValueError("GNU release has no numeric glibc requirements")
        digest = hashlib.sha256()
        os.lseek(fd, 0, os.SEEK_SET)
        while block := os.read(fd, 1024 * 1024):
            digest.update(block)
        if identity(before) != identity(os.fstat(fd)):
            raise ValueError("ELF changed during inspection")
        return {
            "format": "cognivium.linux-release-abi.v1",
            "binary": path.name,
            "sha256": digest.hexdigest(),
            "bytes": before.st_size,
            "architecture": expected_arch,
            "interpreter": interpreter,
            "needed": sorted(set(needed)),
            "version_needs": required,
            "max_glibc": max(glibc, key=version),
            "allowed_glibc": max_glibc,
            "scope": "direct-elf-abi; runtime and external model libraries require separate validation",
        }
    finally:
        os.close(fd)
