import unittest

from strictdecode import ErrorCategory, decode, is_valid, validate
from strictdecode.decoder import DecodedResult
from strictdecode.errors import StrictDecodeError


class ApiContractTests(unittest.TestCase):
    def test_lenient_records_errors_but_never_raises(self):
        raw = b"a\xed\xa0\x80b"
        result = decode(raw, "utf-8", strict=False)
        self.assertFalse(result.valid)
        self.assertEqual(result.errors[0].category, ErrorCategory.INVALID_SURROGATE)
        self.assertTrue(result.text.startswith("a"))
        self.assertTrue(result.text.endswith("b"))

    def test_strict_error_carries_full_classification(self):
        raw = b"\xed\xa0\x80" + b"\xc0\xaf"
        with self.assertRaises(StrictDecodeError) as ctx:
            decode(raw, "utf-8", strict=True)
        categories = [error.category for error in ctx.exception.errors]
        self.assertIn(ErrorCategory.INVALID_SURROGATE, categories)
        self.assertIn(ErrorCategory.OVERLONG_ENCODING, categories)

    def test_embedded_nul_bytes_are_preserved(self):
        raw = b"a\x00b\x00c"
        result = decode(raw, "utf-8", strict=True)
        self.assertEqual(result.text, "a\x00b\x00c")

    def test_empty_input_is_valid_for_every_encoding(self):
        for encoding in (
            None,
            "utf-8",
            "utf-16-le",
            "utf-16-be",
            "utf-32-le",
            "utf-32-be",
        ):
            with self.subTest(encoding=encoding):
                self.assertTrue(is_valid(b"", encoding))
                self.assertEqual(decode(b"", encoding, strict=True).text, "")

    def test_unknown_encoding_raises_lookup_error(self):
        with self.assertRaises(LookupError):
            decode(b"abc", "not-a-real-encoding")

    def test_result_equality_and_repr(self):
        first = decode("ok".encode("utf-8"), strict=True)
        second = decode("ok".encode("utf-8"), strict=True)
        self.assertEqual(first, second)
        self.assertIn("utf-8", repr(first))
        self.assertIsInstance(first, DecodedResult)

    def test_auto_detection_defaults_to_utf8(self):
        result = decode("plain".encode("utf-8"))
        self.assertEqual(result.encoding, "utf-8")
        self.assertFalse(result.bom_removed)

    def test_invalid_input_is_consistent_between_validate_and_decode(self):
        raw = b"\xff\xfeA\x00"
        validated = validate(raw, "utf-16-be")
        self.assertEqual(
            validated.errors[0].category, ErrorCategory.REVERSED_BOM
        )
        with self.assertRaises(StrictDecodeError):
            decode(raw, "utf-16-be", strict=True)


if __name__ == "__main__":
    unittest.main()
