import unittest

from strictdecode import ErrorCategory, decode, validate


TEXT = "mixed 混合 text 𩸽"


class Utf16Tests(unittest.TestCase):
    def test_round_trip_both_orders(self):
        for encoding in ("utf-16-le", "utf-16-be"):
            raw = TEXT.encode(encoding)
            result = decode(raw, encoding)
            self.assertTrue(result.valid)
            self.assertEqual(result.text, TEXT)

    def test_unpaired_high_surrogate(self):
        raw = "ab".encode("utf-16-le") + b"\x00\xd8"
        self.assertEqual(
            validate(raw, "utf-16-le").errors[0].category,
            ErrorCategory.INVALID_SURROGATE,
        )

    def test_lone_low_surrogate(self):
        raw = b"\x00\xdc" + "z".encode("utf-16-le")
        self.assertEqual(
            validate(raw, "utf-16-le").errors[0].category,
            ErrorCategory.INVALID_SURROGATE,
        )

    def test_truncated_code_unit(self):
        result = validate("ab".encode("utf-16-le") + b"X", "utf-16-le")
        self.assertEqual(
            result.errors[0].category, ErrorCategory.TRUNCATED_SEQUENCE
        )

    def test_valid_surrogate_pair_round_trip(self):
        raw = "😀".encode("utf-16-le")
        self.assertEqual(decode(raw, "utf-16-le").text, "😀")


class Utf32Tests(unittest.TestCase):
    def test_round_trip_both_orders(self):
        for encoding in ("utf-32-le", "utf-32-be"):
            raw = TEXT.encode(encoding)
            result = decode(raw, encoding)
            self.assertTrue(result.valid)
            self.assertEqual(result.text, TEXT)

    def test_surrogate_unit(self):
        result = validate(b"\x00\xd8\x00\x00", "utf-32-le")
        self.assertEqual(
            result.errors[0].category, ErrorCategory.INVALID_SURROGATE
        )

    def test_out_of_range_unit(self):
        result = validate(b"\x00\x00\x11\x00", "utf-32-le")
        self.assertEqual(
            result.errors[0].category, ErrorCategory.OUT_OF_RANGE
        )

    def test_truncated_unit(self):
        result = validate(b"A\x00\x00", "utf-32-le")
        self.assertEqual(
            result.errors[0].category, ErrorCategory.TRUNCATED_SEQUENCE
        )


if __name__ == "__main__":
    unittest.main()
