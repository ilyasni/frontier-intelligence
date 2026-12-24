"""Баланс feed после удаления явных дублей; не доказательство независимости авторов."""

from collections import Counter
from typing import Any

from shared.provenance import ProvenancePost, exact_artifact_groups


def artifact_source_balance(posts: list[ProvenancePost]) -> tuple[float, dict[str, Any]]:
    """Gini–Simpson по одному наблюдению на canonical URL / совпавший заголовок.

    Ранний наблюдаемый feed — воспроизводимый proxy источника артефакта, не
    установленный автор. Одинаковый post_id не получает вес дважды даже при
    пересечении сохранённых semantic clusters. Одиночные артефакты обязательны:
    exact_artifact_groups возвращает только группы с двумя и более постами.
    """
    unique = {post.post_id: post for post in posts}
    groups = exact_artifact_groups(list(unique.values()))
    grouped_ids = {post.post_id for group in groups for post in group}
    representatives = [
        min(group, key=lambda post: (post.published_at, post.post_id))
        for group in groups
    ]
    representatives.extend(post for pid, post in unique.items() if pid not in grouped_ids)
    counts = Counter(post.source_id for post in representatives)
    total = sum(counts.values())
    score = 1.0 - sum((count / total) ** 2 for count in counts.values()) if total else 0.0
    return round(max(0.0, min(1.0, score)), 4), {
        "mode": "artifact_simpson_v1",
        "unit": "exact_artifact_earliest_observed_feed",
        "raw_post_count": len(unique),
        "artifact_count": total,
        "artifact_source_distribution": dict(sorted(counts.items())),
    }
