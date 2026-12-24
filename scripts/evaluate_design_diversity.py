"""Воспроизводимая проверка баланса на замороженной агентной разметке design.

Запуск на сервере из корня: python scripts/evaluate_design_diversity.py
Не обращается к БД, сети, LLM и не измеряет качество всего детектора трендов.
"""
from datetime import datetime
import hashlib
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from shared.provenance import ProvenancePost
from worker.services.source_diversity import artifact_source_balance


def evaluate() -> dict:
    fixtures = ROOT / "tests/fixtures"
    labels_path = fixtures / "design_diversity_labels_20261020.json"
    labels = {case["case_id"]: case for case in json.loads(labels_path.read_text(encoding="utf-8"))["cases"]}
    evidence = json.loads((fixtures / "design_diversity_evidence_20261020.json").read_text(encoding="utf-8"))
    results = []
    threshold = 0.28
    for case in evidence["cases"]:
        posts = [
            ProvenancePost(
                post_id=p["post_id"], source_id=p["source_id"], url=p["url"],
                title=p["title_key"], published_at=datetime.fromisoformat(p["published_at"]),
            )
            for p in case["posts"]
        ]
        # Старая формула зафиксирована здесь как контроль, не рабочий алгоритм.
        source_count = len({p.source_id for p in posts})
        old = round(0.0 if source_count <= 1 else min(1.0, source_count / max(case["semantic_count"], 2)), 4)
        new, details = artifact_source_balance(posts)
        expected = labels[case["case_id"]]["source_balance"] == "pass"
        results.append({
            "case_id": case["case_id"], "expected_balance": expected,
            "before_diversity": old, "after_diversity": new,
            "before_matches": (old >= threshold) == expected,
            "after_matches": (new >= threshold) == expected,
            "artifact_count": details["artifact_count"],
        })
    return {
        "asof": evidence["asof"], "human_validated": False,
        "label_sha256": hashlib.sha256(labels_path.read_bytes()).hexdigest(),
        "threshold": threshold, "case_count": len(results),
        "before_matches": sum(row["before_matches"] for row in results),
        "after_matches": sum(row["after_matches"] for row in results),
        "cases": results,
    }


if __name__ == "__main__":
    print(json.dumps(evaluate(), ensure_ascii=False, indent=2))
