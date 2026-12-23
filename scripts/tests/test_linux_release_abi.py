"""Real ELF compatibility failures for the release inspector."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from linux_release_abi import inspect


class ReleaseAbiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cc = os.environ.get("CC", "/usr/local/gcc-14.2.0/bin/gcc")
        actual = subprocess.check_output([cls.cc, "-dumpfullversion"], text=True).strip()
        if actual != "14.2.0":
            raise RuntimeError("ELF fixtures require GCC 14.2.0")
        machine = subprocess.check_output([cls.cc, "-dumpmachine"], text=True).strip()
        cls.arch = {"x86_64": "x86-64", "aarch64": "arm64"}[machine.split("-")[0]]

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="linux-release-abi-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.source = self.root / "program.c"
        self.source.write_text("int main(void) { return 0; }\n")
        self.binary = self.root / "program"
        self.compile()

    def compile(self, *flags):
        subprocess.run([self.cc, str(self.source), *flags, "-o", str(self.binary)],
                       check=True, capture_output=True)

    def check_binary(self):
        return inspect(self.binary, self.arch, "2.34")

    def test_actual_compatible_executable_and_digest(self):
        report = self.check_binary()
        self.assertEqual(report["sha256"], hashlib.sha256(self.binary.read_bytes()).hexdigest())
        self.assertEqual(report["architecture"], self.arch)
        self.assertIn("libc.so.6", report["needed"])
        self.assertEqual(subprocess.run([str(self.binary)], check=False).returncode, 0)

    def test_architecture_mismatch(self):
        other = "arm64" if self.arch == "x86-64" else "x86-64"
        with self.assertRaisesRegex(ValueError, "architecture"):
            inspect(self.binary, other, "2.34")

    def test_inspection_never_executes_the_candidate(self):
        marker = self.root / "executed"
        self.source.write_text(
            "#include <stdio.h>\nint main(void) { FILE *f = fopen("
            + json.dumps(str(marker)) + ", \"w\"); if (f) fclose(f); return 0; }\n")
        self.compile()
        self.check_binary()
        self.assertFalse(marker.exists())

    def test_cli_requires_an_explicit_baseline(self):
        cli = Path(__file__).resolve().parents[1] / "check-linux-release-abi.py"
        args = [sys.executable, "-B", str(cli), str(self.binary),
                "--expected-arch", self.arch]
        missing = subprocess.run(args, capture_output=True, text=True, check=False)
        self.assertEqual(missing.returncode, 2)
        self.assertEqual(missing.stdout, "")
        accepted = subprocess.run(args + ["--max-glibc", "2.34"],
                                  capture_output=True, text=True, check=False)
        self.assertEqual(accepted.returncode, 0, accepted.stderr)
        self.assertEqual(json.loads(accepted.stdout)["allowed_glibc"], "2.34")

    def test_wrong_interpreter(self):
        self.compile("-Wl,--dynamic-linker=/unexpected/ld.so")
        with self.assertRaisesRegex(ValueError, "interpreter"):
            self.check_binary()

    def test_runtime_search_path(self):
        self.compile("-Wl,-rpath,$ORIGIN/private")
        with self.assertRaisesRegex(ValueError, "search path"):
            self.check_binary()

    def test_static_executable_cannot_pass_the_gnu_gate(self):
        self.compile("-static")
        with self.assertRaisesRegex(ValueError, "interpreter"):
            self.check_binary()

    def test_symlink_and_malformed_input(self):
        link = self.root / "alias"
        link.symlink_to(self.binary)
        with self.assertRaises(OSError):
            inspect(link, self.arch, "2.34")
        self.binary.write_bytes(b"not an ELF" * 10)
        with self.assertRaisesRegex(ValueError, "ELF64"):
            self.check_binary()

    def test_future_glibc_requirement_including_weak_symbol(self):
        provider = self.root / "provider.c"
        provider.write_text("int future(void) { return 0; }\n")
        versions = self.root / "versions.map"
        versions.write_text("GLIBC_2.39 { global: future; local: *; };\n")
        library = self.root / "libm.so.6"
        subprocess.run([self.cc, "-shared", "-fPIC", str(provider),
                        "-Wl,-soname,libm.so.6", "-Wl,--version-script=" + str(versions),
                        "-o", str(library)], check=True, capture_output=True)
        self.source.write_text(
            "extern int future(void) __attribute__((weak));\n"
            "int main(void) { return future ? future() : 0; }\n")
        self.compile("-Wl,--no-as-needed", "-L" + str(self.root), "-l:libm.so.6")
        symbols = subprocess.check_output(["readelf", "-W", "--dyn-syms", str(self.binary)], text=True)
        self.assertRegex(symbols, r"WEAK\s+DEFAULT\s+UND future@GLIBC_2\.39")
        with self.assertRaisesRegex(ValueError, "GLIBC_2.39 exceeds GLIBC_2.34"):
            self.check_binary()
        self.assertEqual(inspect(self.binary, self.arch, "2.39")["max_glibc"], "2.39")
        # The fixture is inspected only: its replacement provider is never run.

    def test_unexpected_dynamic_dependency(self):
        provider = self.root / "provider.c"
        provider.write_text("int surprise(void) { return 0; }\n")
        library = self.root / "libunexpected.so"
        subprocess.run([self.cc, "-shared", "-fPIC", str(provider),
                        "-Wl,-soname,libunexpected.so", "-o", str(library)],
                       check=True, capture_output=True)
        self.compile("-Wl,--no-as-needed", "-L" + str(self.root), "-lunexpected")
        with self.assertRaisesRegex(ValueError, "dynamic dependencies"):
            self.check_binary()


if __name__ == "__main__":
    unittest.main()
