import unittest

from strictdecode import ErrorCategory, decode, validate
from strictdecode.errors import StrictDecodeError


class Utf8ClassificationTests(unittest.TestCase):
    def test_surrogate_encoding_is_rejected(self):
        result = validate(b"a\xed\xa0\x80z")
        self.assertEqual(
            [e.category for e in result.errors],
            [ErrorCategory.INVALID_SURROGATE],
        )
        with self.assertRaises(StrictDecodeError) as ctx:
            decode(b"a\xed\xa0\x80z", strict=True)
        self.assertEqual(ctx.exception.first_category, ErrorCategory.INVALID_SURROGATE)

    def test_high_and_low_surrogate_leads(self):
        for payload in (b"\xed\xbf\xbf", b"\xed\xa0\x80", b"\xed\xbf\xbe"):
            with self.subTest(payload=payload):
                self.assertEqual(
                    validate(payload).errors[0].category,
                    ErrorCategory.INVALID_SURROGATE,
                )

    def test_overlong_encodings(self):
        cases = (
            b"\xc0\xaf",
            b"\xe0\x80\xaf",
            b"\xf0\x80\x80\xaf",
        )
        for payload in cases:
            with self.subTest(payload=payload):
                self.assertEqual(
                    validate(payload).errors[0].category,
                    ErrorCategory.OVERLONG_ENCODING,
                )

    def test_truncated_sequences(self):
        for payload in (b"\xe4\xb8", b"\xe4", b"\xf0\x9f\x98"):
            with self.subTest(payload=payload):
                self.assertEqual(
                    validate(payload).errors[0].category,
                    ErrorCategory.TRUNCATED_SEQUENCE,
                )

    def test_bad_continuation_is_invalid(self):
        result = validate(b"a\xe4b\x80")
        self.assertEqual(
            result.errors[0].category, ErrorCategory.INVALID_SEQUENCE
        )

    def test_lone_continuation_bytes(self):
        result = validate(b"\x80\xbf")
        self.assertTrue(
            all(e.category == ErrorCategory.INVALID_SEQUENCE for e in result.errors)
        )

    def test_out_of_range_leads(self):
        for payload in (b"\xf5\x80\x80\x80", b"\xf7\xbf\xbf\xbf"):
            with self.subTest(payload=payload):
                self.assertEqual(
                    validate(payload).errors[0].category,
                    ErrorCategory.OUT_OF_RANGE,
                )

    def test_illegal_high_leads(self):
        self.assertEqual(
            validate(b"\xfb\xbf\xbf\xbf\xbf").errors[0].category,
            ErrorCategory.INVALID_SEQUENCE,
        )

    def test_lenient_mode_never_raises(self):
        result = decode(b"a\xed\xa0\x80z", strict=False)
        self.assertFalse(result.valid)
        self.assertIn("�", result.text)
        self.assertEqual(result.text[0], "a")
        self.assertEqual(result.text[-1], "z")

    def test_valid_utf8_round_trips(self):
        text = "ASCII 中文 héllo 😀 \t\r\n \u0000"
        result = decode(text.encode("utf-8"))
        self.assertTrue(result.valid)
        self.assertEqual(result.text, text)

    def test_noncharacter_code_points_remain_valid(self):
        text = "x\ufffey\U0010ffffz"
        self.assertTrue(validate(text.encode("utf-8")).valid)


if __name__ == "__main__":
    unittest.main()
