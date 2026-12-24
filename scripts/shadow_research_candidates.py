"""Build a frozen, read-only cross-candidate snapshot for shadow_claim_evidence.py.

Usage: python scripts/shadow_research_candidates.py METRICS SNAPSHOT METADATA OUTPUT
The output has the same ``asof``, ``posts``, and ``candidates`` shape as the
original snapshot. Each candidate contains two works selected by deterministic
retrieval. The original snapshot is never modified.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from worker.services.research_candidates import retrieve_research_pairs  # noqa: E402
from worker.services.research_identity import canonical_research_work  # noqa: E402


def build(metrics_path: Path, snapshot_path: Path, metadata_path: Path,
          output_path: Path, *, max_pairs: int = 150) -> dict:
    if output_path.resolve() in {path.resolve() for path in (metrics_path, snapshot_path, metadata_path)}:
        raise ValueError("output must be separate from frozen inputs")
    metrics = json.loads(metrics_path.read_text(encoding="utf-8-sig"))
    original = json.loads(snapshot_path.read_text(encoding="utf-8-sig"))
    metadata = json.loads(metadata_path.read_text(encoding="utf-8-sig"))
    retrieval = retrieve_research_pairs(metrics["posts"], original["candidates"],
                                         metadata, max_pairs=max_pairs)
    by_post = {post["post_id"]: post for post in metrics["posts"]}
    all_deliveries: dict[tuple[str, str], list[str]] = {}
    for post in sorted(metrics["posts"], key=lambda row: row["post_id"]):
        work_id = canonical_research_work(post.get("url", ""))
        if work_id:
            all_deliveries.setdefault((post["workspace_id"], work_id), []).append(post["post_id"])
    generated = []
    for pair in retrieval["pairs"]:
        # Retrieval scores use one representative per work. Verification must
        # receive every frozen delivery, even if a revision was not a member
        # of any active candidate used to retrieve the pair.
        doc_ids = list(dict.fromkeys(doc_id for work_id in pair["work_ids"]
                                     for doc_id in all_deliveries[(pair["workspace_id"], work_id)]))
        workspace_ids = {by_post[doc_id]["workspace_id"] for doc_id in doc_ids}
        if len(workspace_ids) != 1:
            raise ValueError("cross_workspace_research_pair")
        workspace_id = workspace_ids.pop()
        if pair["workspace_id"] != workspace_id:
            raise ValueError("retrieval_workspace_mismatch")
        identity = hashlib.sha256("|".join([workspace_id, *pair["work_ids"]]).encode()).hexdigest()[:20]
        generated.append({"id": "research-cross:" + identity,
                          "workspace_id": workspace_id,
                          "title": " | ".join(str(title or work) for title, work in
                                              zip(pair["titles"], pair["work_ids"])),
                          "signal_stage": "weak", "signal_score": 0.0,
                          "doc_ids": doc_ids,
                          "explainability": {"research_retrieval": pair}})
    result = {"asof": original["asof"], "posts": original["posts"],
              "candidates": generated,
              "research_retrieval": {key: value for key, value in retrieval.items() if key != "pairs"}}
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = output_path.with_name(output_path.name + ".tmp")
    with temporary.open("w", encoding="utf-8") as file:
        json.dump(result, file, ensure_ascii=False, indent=2)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())
    temporary.replace(output_path)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("metrics", type=Path)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("metadata", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--max-pairs", type=int, default=150)
    args = parser.parse_args()
    result = build(args.metrics, args.snapshot, args.metadata, args.output,
                   max_pairs=args.max_pairs)
    print(json.dumps(result["research_retrieval"], ensure_ascii=False))
