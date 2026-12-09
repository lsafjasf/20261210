import unittest

from strictdecode import ErrorCategory, decode, is_valid, validate
from strictdecode import bom


class BomDetectionTests(unittest.TestCase):
    def test_detect_utf32_before_utf16(self):
        encoding, size = bom.detect_bom(b"\xff\xfe\x00\x00")
        self.assertEqual(encoding, bom.UTF32LE)
        self.assertEqual(size, 4)

    def test_detect_each_family(self):
        self.assertEqual(bom.detect_bom(b"\xef\xbb\xbfabc"), (bom.UTF8, 3))
        self.assertEqual(bom.detect_bom(b"\xfe\xff\x00A"), (bom.UTF16BE, 2))
        self.assertEqual(bom.detect_bom(b"\x00\x00\xfe\xffA"), (bom.UTF32BE, 4))

    def test_forward_bom_is_stripped_and_valid(self):
        text = "跨平台文本"
        cases = (
            (bom.BOM_UTF8 + text.encode("utf-8"), None),
            (text.encode("utf-16"), None),
            (text.encode("utf-32"), None),
        )
        for raw, declared in cases:
            result = decode(raw, declared)
            self.assertTrue(result.valid, raw[:4])
            self.assertTrue(result.bom_removed)
            self.assertEqual(result.text, text)

    def test_reversed_utf8_bom(self):
        result = validate(b"\xbf\xbb\xefabc", "utf-8")
        self.assertEqual(result.errors[0].category, ErrorCategory.REVERSED_BOM)
        self.assertFalse(is_valid(b"\xbf\xbb\xefabc", "utf-8"))

    def test_reversed_utf16_boms(self):
        result = validate(b"\xff\xfeA\x00", "utf-16-be")
        self.assertEqual(result.errors[0].category, ErrorCategory.REVERSED_BOM)

    def test_le_noncharacter_marks_are_valid_data(self):
        # FE FF / FF FE in an explicitly little-endian stream are legal
        # code units (U+FEFF / U+FFFE), not reversed byte order marks.
        self.assertTrue(validate("\ufeff".encode("utf-16-le"), "utf-16-le").valid)
        self.assertTrue(validate("\ufffe".encode("utf-16-le"), "utf-16-le").valid)
        self.assertTrue(validate("\ufeff".encode("utf-32-le"), "utf-32-le").valid)

    def test_reversed_utf32_boms(self):
        result = validate(b"\xff\xfe\x00\x00", "utf-32-be")
        self.assertEqual(result.errors[0].category, ErrorCategory.REVERSED_BOM)

    def test_reversed_bom_strict_raises(self):
        from strictdecode.errors import StrictDecodeError

        with self.assertRaises(StrictDecodeError) as ctx:
            decode(b"\xff\xfeA\x00", "utf-16-be", strict=True)
        self.assertEqual(ctx.exception.first_category, ErrorCategory.REVERSED_BOM)

    def test_explicit_encoding_accepts_matching_bom(self):
        raw = "ok".encode("utf-16-be")
        result = validate(raw, "utf-16-be")
        self.assertEqual(result.encoding, bom.UTF16BE)
        self.assertTrue(result.valid)

    def test_alias_normalization(self):
        self.assertEqual(bom.normalize_encoding("UTF16_LE"), bom.UTF16LE)
        self.assertEqual(bom.normalize_encoding("utf32be"), bom.UTF32BE)
        self.assertIsNone(bom.normalize_encoding("nonsense"))


if __name__ == "__main__":
    unittest.main()
