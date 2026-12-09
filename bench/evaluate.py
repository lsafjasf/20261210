"""Acceptance evaluation: rejection, restoration, and category confusion."""

from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from strictdecode import decode, validate  # noqa: E402
from bench.corpus import illegal_samples, legal_samples  # noqa: E402


def evaluate() -> dict[str, float]:
    legal = legal_samples()
    illegal = illegal_samples(per_encoding=400)

    rejected = sum(
        1 for raw, encoding, _ in illegal if not validate(raw, encoding).valid
    )
    illegal_acceptance = 1.0 - rejected / len(illegal)

    restored = sum(
        1
        for raw, encoding, expected in legal
        if decode(raw, encoding, strict=True).text == expected
    )
    restoration_rate = restored / len(legal)

    confusion: dict[tuple[str, str], int] = {}
    exact = 0
    for raw, encoding, expected in illegal:
        observed = validate(raw, encoding).errors[0].category
        if observed == expected:
            exact += 1
        else:
            key = (expected, observed)
            confusion[key] = confusion.get(key, 0) + 1

    confusion_rate = 1.0 - exact / len(illegal)

    return {
        "legal_samples": float(len(legal)),
        "illegal_samples": float(len(illegal)),
        "illegal_acceptance_rate": illegal_acceptance,
        "restoration_rate": restoration_rate,
        "category_confusion_rate": confusion_rate,
        "confusions": confusion,
    }


def main() -> int:
    metrics = evaluate()
    print("acceptance evaluation")
    print(f"  legal samples           : {metrics['legal_samples']:.0f}")
    print(f"  illegal samples         : {metrics['illegal_samples']:.0f}")
    print(
        "  illegal acceptance rate : "
        f"{metrics['illegal_acceptance_rate']:.4%} (target 0%)"
    )
    print(
        "  legal restoration rate  : "
        f"{metrics['restoration_rate']:.4%} (target 100%)"
    )
    print(
        "  category confusion rate : "
        f"{metrics['category_confusion_rate']:.4%} (target < 0.1%)"
    )
    if metrics["confusions"]:
        print("  confusion detail:")
        for (expected, observed), count in sorted(
            metrics["confusions"].items(), key=lambda item: -item[1]
        ):
            print(f"    {expected} -> {observed}: {count}")

    passed = (
        metrics["illegal_acceptance_rate"] == 0.0
        and metrics["restoration_rate"] == 1.0
        and metrics["category_confusion_rate"] < 0.001
    )
    print("  RESULT                  :", "PASS" if passed else "FAIL")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
