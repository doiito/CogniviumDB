"""Regressions for the public image, editable Wiki and privacy boundaries."""
import importlib.util
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'scripts'))
spec = importlib.util.spec_from_file_location('guard', ROOT / 'scripts/check-public-export.py')
guard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(guard)


class ExportTest(unittest.TestCase):
    def test_banner_identity(self):
        data = (ROOT / guard.BANNER.decode()).read_bytes()
        self.assertEqual(guard.inspect(guard.BANNER, data), set())
        for content in (data + b'changed', data[:-1]):
            self.assertIn('unreviewed README banner', guard.inspect(guard.BANNER, content))
        self.assertIn('unreviewed binary', guard.inspect(b'assets/other.png', data))

    def test_wiki_is_editable_but_scanned(self):
        for name in (b'docs/wiki/ARCHITECTURE_OVERVIEW.md', b'docs/wiki/ARCHITECTURE_OVERVIEW.en.md',
                     b'docs/wiki/ARCHITECTURE_OVERVIEW.ja.md'):
            self.assertEqual(guard.inspect(name, b'# Architecture\nUpdated text.'), set())
            cases = [(b'/dev-' + b'data/work/db', 'host path'),
                     (b'10.' + b'23.45.67', 'network address'),
                     (b'ghp_' + b'a' * 36, 'credential'),
                     (b'\x00data', 'unreviewed binary')]
            for content, reason in cases:
                with self.subTest(name=name, reason=reason):
                    self.assertIn(reason, guard.inspect(name, content))

    def test_other_docs_and_agent_files_stay_blocked(self):
        for name in (b'docs/adr/design.md', b'docs/design.md', b'docs/wiki/adr/hidden.md',
                     b'docs/wiki/file.txt', b'docs/wiki/AGENTS.md', b'AGENT.md'):
            with self.subTest(name=name):
                self.assertIn('excluded file', guard.inspect(name, b'# Documentation'))

    def test_generated_test_data_stays_private(self):
        for name in (b'target-test-data/.gitignore', b'target-test-data/result.json',
                     b'crates/example/target-test-data/db.data'):
            with self.subTest(name=name):
                self.assertIn('excluded file', guard.inspect(name, b'generated data'))


if __name__ == '__main__':
    unittest.main()
