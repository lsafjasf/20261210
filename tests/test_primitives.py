import unittest

from versionstore.bloom import BloomFilter
from versionstore.encoding import decode_entry, encode_entry, encode_u32, decode_u32


class EncodingTest(unittest.TestCase):
    def test_entry_roundtrip_value_and_tombstone(self):
        for value in (b"hello", b"", None):
            blob = encode_entry(b"k", 42, value)
            key, seqno, decoded, offset = decode_entry(blob, 0)
            self.assertEqual((key, seqno, decoded, offset), (b"k", 42, value, len(blob)))

    def test_u32_roundtrip(self):
        self.assertEqual(decode_u32(encode_u32(123456))[0], 123456)


class BloomTest(unittest.TestCase):
    def test_no_false_negatives_and_low_false_positives(self):
        keys = [b"key-%06d" % i for i in range(5000)]
        bloom = BloomFilter.build(keys)
        self.assertTrue(all(bloom.might_contain(key) for key in keys))
        false_positives = sum(
            bloom.might_contain(b"absent-%06d" % i) for i in range(5000)
        )
        self.assertLess(false_positives / 5000, 0.03)

    def test_serialization_roundtrip(self):
        bloom = BloomFilter.build([b"a", b"b", b"c"])
        restored, _ = BloomFilter.from_bytes(bloom.to_bytes())
        self.assertTrue(restored.might_contain(b"a"))
        self.assertEqual(restored.bit_count, bloom.bit_count)


if __name__ == "__main__":
    unittest.main()
