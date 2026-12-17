"""Run with python test_ex2.py [path-to-ex2]."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

EXE = Path(sys.argv.pop(1) if len(sys.argv) > 1 else 'ex2.exe' if os.name == 'nt' else 'ex2').resolve()


class MergeTests(unittest.TestCase):
    def merge(self, files, expected, block=3):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            names = [f'{i}.txt' for i in range(len(files))]
            for name, data in zip(names, files):
                (root / name).write_bytes(data)
            for mode, limit in [(1, 1), (2, 1), (2, 2), (2, 8)]:
                with self.subTest(mode=mode, limit=limit):
                    result = subprocess.run(
                        [EXE, 'out', str(block), str(mode), str(limit), *names],
                        cwd=root, capture_output=True, timeout=20)
                    if expected is None:
                        self.assertNotEqual(result.returncode, 0)
                        self.assertIn(b'0.txt', result.stderr)
                        continue
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual((root / 'out').read_bytes(),
                                     expected.replace('\n', os.linesep).encode())
                    if mode == 2:
                        totals = dict.fromkeys(names, 0)
                        for row in (root / 'read_completion.log').read_text().splitlines():
                            name, size, unit = row.split()
                            self.assertLessEqual(int(size), block)
                            totals[name] += int(size)
                        self.assertEqual(list(totals.values()), list(map(len, files)))

    def test_ties_and_boundaries(self):
        self.merge([b'1 a\r\n1 b\n3 last', b'', b'-1 x\n1 c\n'],
                   '-1 x\n1 a\n1 b\n1 c\n3 last\n', 1)

    def test_empty(self):
        self.merge([b'', b''], '')

    def test_errors(self):
        for invalid in [b'12x bad\n', b'2 later\n1 earlier\n']:
            self.merge([invalid, b'3 ok\n'], None)

    def test_multiple_output_buffers(self):
        line = '0 ' + 'x' * 1021 + '\n'
        self.merge([line.encode() * 3100], line * 3100, 65536)


if __name__ == '__main__':
    unittest.main()
