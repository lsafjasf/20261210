import unittest

from strictdecode import decode, validate


ENCODINGS = (
    "utf-8",
    "utf-16-le",
    "utf-16-be",
    "utf-32-le",
    "utf-32-be",
)


class CrossPlatformTests(unittest.TestCase):
    def test_line_endings_preserved_exactly(self):
        text = "line1\r\nline2\nline3\rlone\ttab\u0000nul\u2028sep"
        for encoding in ENCODINGS:
            with self.subTest(encoding=encoding):
                raw = text.encode(encoding)
                result = decode(raw, encoding)
                self.assertTrue(result.valid)
                self.assertEqual(result.text, text)

    def test_bom_variants_round_trip(self):
        text = "跨平台 text / te×t"
        for encoding in ("utf-8", "utf-16", "utf-32"):
            with self.subTest(encoding=encoding):
                result = decode(text.encode(encoding))
                self.assertTrue(result.valid)
                self.assertEqual(result.text, text)

    def test_full_unicode_plane_coverage(self):
        samples = [
            chr(0x0000),
            chr(0x007F),
            chr(0x0080),
            chr(0x07FF),
            chr(0x0800),
            chr(0xFFFF),
            chr(0x10000),
            chr(0x10FFFF),
            "日本語한국어русскийελληνικά",
        ]
        text = "".join(samples)
        for encoding in ENCODINGS:
            with self.subTest(encoding=encoding):
                self.assertEqual(decode(text.encode(encoding), encoding).text, text)

    def test_empty_and_pure_ascii(self):
        self.assertEqual(decode(b"").text, "")
        self.assertTrue(validate(b"").valid)
        raw = b"plain ascii 123 !@#"
        result = decode(raw)
        self.assertTrue(result.valid)
        self.assertEqual(result.text, raw.decode("ascii"))

    def test_strict_and_lenient_agree_on_legal_input(self):
        text = "legal\r\n文本😀"
        for encoding in ENCODINGS:
            raw = text.encode(encoding)
            self.assertEqual(decode(raw, encoding, strict=True).text, text)
            self.assertEqual(decode(raw, encoding, strict=False).text, text)


if __name__ == "__main__":
    unittest.main()
