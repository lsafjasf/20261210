from __future__ import annotations

import unittest

from crossdb_migrate import (
    FieldSpec,
    SchemaSpec,
    UnknownDatabaseVersion,
    VersionIdentity,
    VersionRegistry,
    VersionSpec,
    check_compatibility,
)


def order_schema(**overrides: object) -> SchemaSpec:
    fields = [
        FieldSpec("id", "integer", bit_width=64),
        FieldSpec(
            "total",
            "decimal",
            precision=18,
            scale=2,
            unit="currency:CNY",
        ),
        FieldSpec(
            "status",
            "enum",
            enum_codes=((1, "pending"), (2, "paid"), (3, "cancelled")),
        ),
        FieldSpec(
            "paid_at",
            "timestamp",
            nullable=True,
            timezone="UTC",
        ),
        FieldSpec("note", "string", char_length=200),
    ]
    return SchemaSpec("orders", tuple(fields))


class CompatibilityTests(unittest.TestCase):
    def test_identical_schema_passes(self) -> None:
        report = check_compatibility(order_schema(), order_schema())
        self.assertTrue(report.ok)
        self.assertEqual(report.blockers, ())

    def test_unit_change_is_blocked(self) -> None:
        source = order_schema()
        target = SchemaSpec(
            "orders",
            tuple(
                FieldSpec(
                    item.name,
                    item.logical_type,
                    nullable=item.nullable,
                    unit="currency:USD" if item.name == "total" else item.unit,
                    encoding=item.encoding,
                    enum_codes=item.enum_codes,
                    precision=item.precision,
                    scale=item.scale,
                    char_length=item.char_length,
                    timezone=item.timezone,
                    bit_width=item.bit_width,
                )
                for item in source.fields
            ),
        )
        report = check_compatibility(source, target)
        self.assertFalse(report.ok)
        self.assertEqual(report.blockers[0].code, "unit_changed")

    def test_enum_code_relabel_is_blocked(self) -> None:
        source = order_schema()
        fields = list(source.fields)
        fields[2] = FieldSpec(
            "status",
            "enum",
            enum_codes=((1, "pending"), (2, "settled"), (3, "cancelled")),
        )
        report = check_compatibility(source, SchemaSpec("orders", tuple(fields)))
        self.assertEqual(report.blockers[0].code, "enum_label_changed")

    def test_precision_narrowing_is_blocked(self) -> None:
        source = order_schema()
        fields = list(source.fields)
        fields[1] = FieldSpec(
            "total",
            "decimal",
            precision=12,
            scale=2,
            unit="currency:CNY",
        )
        report = check_compatibility(source, SchemaSpec("orders", tuple(fields)))
        self.assertEqual(report.blockers[0].code, "decimal_capacity_narrowed")

    def test_nullability_tightening_is_blocked(self) -> None:
        source = order_schema()
        fields = list(source.fields)
        fields[3] = FieldSpec(
            "paid_at", "timestamp", nullable=False, timezone="UTC"
        )
        report = check_compatibility(source, SchemaSpec("orders", tuple(fields)))
        self.assertEqual(report.blockers[0].code, "nullability_tightened")

    def test_unbounded_to_bounded_string_is_blocked(self) -> None:
        source = SchemaSpec("orders", (FieldSpec("note", "string"),))
        target = SchemaSpec(
            "orders", (FieldSpec("note", "string", char_length=100),)
        )
        report = check_compatibility(source, target)
        self.assertFalse(report.ok)
        self.assertEqual(report.blockers[0].code, "unbounded_string_bounded")

    def test_integer_widening_is_informational(self) -> None:
        source = SchemaSpec("t", (FieldSpec("id", "integer", bit_width=32),))
        target = SchemaSpec("t", (FieldSpec("id", "integer", bit_width=64),))
        report = check_compatibility(source, target)
        self.assertTrue(report.ok)
        self.assertEqual(report.findings[0].code, "integer_width_widened")

    def test_default_change_is_blocked(self) -> None:
        source = SchemaSpec(
            "t",
            (
                FieldSpec(
                    "total",
                    "decimal",
                    precision=10,
                    scale=2,
                    has_default=True,
                    default="0.00",
                ),
            ),
        )
        target = SchemaSpec(
            "t",
            (
                FieldSpec(
                    "total",
                    "decimal",
                    precision=10,
                    scale=2,
                    has_default=True,
                    default="1.00",
                ),
            ),
        )
        report = check_compatibility(source, target)
        self.assertEqual(report.blockers[0].code, "default_changed")

    def test_collation_change_is_blocked(self) -> None:
        source = SchemaSpec(
            "t", (FieldSpec("name", "string", collation="utf8mb4_bin"),)
        )
        target = SchemaSpec(
            "t", (FieldSpec("name", "string", collation="utf8mb4_ci"),)
        )
        report = check_compatibility(source, target)
        self.assertEqual(report.blockers[0].code, "collation_changed")


class VersionRegistryTests(unittest.TestCase):
    def test_exact_identity_resolves(self) -> None:
        registry = VersionRegistry()
        spec = VersionSpec(
            VersionIdentity("mysql", "8.0.36"),
            order_schema(),
            frozenset({"shadow_read", "dual_write", "transactional_cutover"}),
        )
        registry.register(spec)
        self.assertEqual(registry.resolve(spec.identity), spec)

    def test_near_version_is_never_guessed(self) -> None:
        registry = VersionRegistry()
        registry.register(
            VersionSpec(
                VersionIdentity("mysql", "8.0.36"),
                order_schema(),
                frozenset({"shadow_read"}),
            )
        )
        with self.assertRaises(UnknownDatabaseVersion):
            registry.resolve_exact("mysql", "8.0.35")

    def test_conflicting_registration_is_rejected(self) -> None:
        registry = VersionRegistry()
        identity = VersionIdentity("mysql", "8.0.36")
        registry.register(VersionSpec(identity, order_schema()))
        with self.assertRaises(ValueError):
            registry.register(VersionSpec(identity, SchemaSpec("other", ()) ))


if __name__ == "__main__":
    unittest.main()
