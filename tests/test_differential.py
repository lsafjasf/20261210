import os
import random
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from strictdecode import bom, validate


class DifferentialTests(unittest.TestCase):
    def test_verdict_matches_builtin_strict_decoder(self):
        rng = random.Random(424242)
        explicit = (
            bom.UTF8,
            bom.UTF16LE,
            bom.UTF16BE,
            bom.UTF32LE,
            bom.UTF32BE,
        )
        python_names = {
            bom.UTF8: "utf-8",
            bom.UTF16LE: "utf-16-le",
            bom.UTF16BE: "utf-16-be",
            bom.UTF32LE: "utf-32-le",
            bom.UTF32BE: "utf-32-be",
        }

        for _ in range(4000):
            encoding = rng.choice(explicit)
            length = rng.randrange(0, 40)
            raw = bytes(rng.randrange(256) for _ in range(length))

            try:
                raw.decode(python_names[encoding])
                builtin_valid = True
            except UnicodeDecodeError:
                builtin_valid = False

            ours = validate(raw, encoding).valid
            self.assertEqual(
                ours,
                builtin_valid,
                msg=(encoding, raw.hex()),
            )

    def test_every_error_category_is_actually_reachable(self):
        from strictdecode.errors import ErrorCategory

        from bench.corpus import illegal_samples

        seen = {
            error.category
            for raw, encoding, _ in illegal_samples(per_encoding=100)
            for error in validate(raw, encoding).errors
        }
        self.assertTrue(ErrorCategory.ALL.issubset(seen))


if __name__ == "__main__":
    unittest.main()
