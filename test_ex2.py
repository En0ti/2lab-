import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

EXE = Path(sys.argv.pop(1) if len(sys.argv) > 1 else 'ex2.exe' if os.name == 'nt' else 'ex2').resolve()


class MergeTests(unittest.TestCase):
    def test_config(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            data = b'1 ' + b'x' * 4093 + b'\r\n2 last'
            (root / 'in').write_bytes(data)
            for flag, block in [('', 3), ('direct=0', 3), ('direct=1', 4096),
                                ('direct=1', 3), ('direct=2', 4096)]:
                for mode in (1, 2):
                    with self.subTest(flag=flag, block=block, mode=mode):
                        config = (f'input=in\noutput=out\nmode={mode}\n'
                                  f'block_size={block}\nconcurrency=8\n{flag}\n')
                        (root / 'config2.ini').write_text(config)
                        result = subprocess.run([EXE], cwd=root, capture_output=True, timeout=20)
                        direct = flag == 'direct=1'
                        if flag == 'direct=2' or (direct and (os.name != 'nt' or block == 3)):
                            self.assertEqual(result.returncode, 1)
                            self.assertIn(b'direct', result.stderr.lower())
                            continue
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertIn(b'input: direct' if direct else b'input: buffered', result.stdout)
                        self.assertEqual((root / 'out').read_text(), '1 ' + 'x' * 4093 + '\n2 last\n')

    def merge(self, files, expected, block=3, direct=False):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            names = [f'{i}.txt' for i in range(len(files))]
            for name, data in zip(names, files):
                (root / name).write_bytes(data)
            for mode, limit in [(1, 1), (2, 1), (2, 2), (2, 8)]:
                with self.subTest(mode=mode, limit=limit):
                    result = subprocess.run(
                        [EXE, *(['--direct'] if direct else []), 'out', str(block), str(mode), str(limit), *names],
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

    @unittest.skipUnless(os.name == 'nt', 'Direct reading requires Windows')
    def test_direct(self):
        line = '1 ' + 'x' * 4094
        self.merge([line.encode(), b'', b'1 b\n2 c'], line + '\n1 b\n2 c\n', 4096, direct=True)
        self.merge([b'2 later\n1 earlier\n', b'3 ok\n'], None, 4096, direct=True)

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
