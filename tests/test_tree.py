import os
import random
import unittest

from verificationtree import (
    IsolatedReader,
    VerificationArchive,
    digest_inner,
    digest_leaf,
)
from verificationtree.tree import root_of_leaves


class TreeTests(unittest.TestCase):
    def setUp(self) -> None:
        rng = random.Random(11)
        self.objects = {
            f"obj-{index}": [rng.randbytes(64) for _ in range(5)]
            for index in range(4)
        }
        self.archive = VerificationArchive.build(self.objects, 64)

    def test_leaf_digest_is_domain_separated(self) -> None:
        data = b"hello"
        self.assertNotEqual(digest_leaf(data), digest_inner(data.hex(), data.hex()))

    def test_odd_number_of_leaves_duplicates_last(self) -> None:
        leaves = [digest_leaf(bytes([index])) for index in range(3)]
        expected = digest_inner(
            digest_inner(leaves[0], leaves[1]),
            digest_inner(leaves[2], leaves[2]),
        )
        self.assertEqual(root_of_leaves(leaves), expected)

    def test_root_changes_when_any_block_changes(self) -> None:
        before = self.archive.root_hash
        object_id = self.archive.object_ids[0]
        block = bytearray(self.archive.store.get(object_id, 1))
        block[0] ^= 0xFF
        self.archive.store.replace(object_id, 1, bytes(block))
        tampered_objects = {
            oid: [
                bytes(block)
                if (oid, index) == (object_id, 1)
                else self.archive.store.get(oid, index)
                for index in range(len(blocks))
            ]
            for oid, blocks in self.objects.items()
        }
        rebuilt = VerificationArchive.build(tampered_objects, 64)
        self.assertNotEqual(rebuilt.root_hash, before)

    def test_healthy_read_returns_original_bytes(self) -> None:
        reader = IsolatedReader(self.archive)
        for object_id, blocks in self.objects.items():
            self.assertEqual(reader.read_object(object_id), b"".join(blocks))

    def test_node_id_format(self) -> None:
        tree = self.archive.object_trees["obj-0"]
        self.assertEqual(tree.leaf_node_id(2), "L000002")


if __name__ == "__main__":
    unittest.main()
