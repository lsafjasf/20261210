"""Cooperative sticky assignment.

Only partitions that must move are revoked; every partition that can stay
with its current owner does, which keeps consumption pause bounded to the
migrated subset.
"""

from __future__ import annotations


def cooperative_sticky_assignment(
    member_ids: list[str],
    partitions: list[int],
    previous: dict[str, set[int]],
    leaving: set[str] | None = None,
) -> dict[str, set[int]]:
    leaving = leaving or set()
    targets = [m for m in member_ids if m not in leaving]
    if not targets:
        return {}

    member_count = len(targets)
    base, remainder = divmod(len(partitions), member_count)
    quotas = {
        member: base + (1 if idx < remainder else 0)
        for idx, member in enumerate(targets)
    }

    assignment: dict[str, set[int]] = {member: set() for member in targets}
    unassigned: list[int] = []

    # Sticky phase: keep existing ownership, respecting the new quota.
    for partition in partitions:
        keeper = next(
            (
                member
                for member in targets
                if partition in previous.get(member, set())
            ),
            None,
        )
        if keeper is not None and len(assignment[keeper]) < quotas[keeper]:
            assignment[keeper].add(partition)
        else:
            unassigned.append(partition)

    # Balance phase: hand freed partitions to the least-loaded members.
    load = sorted(
        ((len(assignment[m]), idx, m) for idx, m in enumerate(targets)),
    )
    cursor = 0
    for partition in unassigned:
        while len(assignment[load[cursor][2]]) >= quotas[load[cursor][2]]:
            cursor = (cursor + 1) % len(load)
        member = load[cursor][2]
        assignment[member].add(partition)
        load.sort()
        cursor = 0

    return assignment


def migration_plan(
    old: dict[str, set[int]],
    new: dict[str, set[int]],
) -> tuple[dict[str, set[int]], dict[str, set[int]]]:
    """Return (revocations, grants) per member between two assignments."""
    members = old.keys() | new.keys()
    revocations = {
        member: old.get(member, set()) - new.get(member, set())
        for member in members
    }
    grants = {
        member: new.get(member, set()) - old.get(member, set())
        for member in members
    }
    return revocations, grants
