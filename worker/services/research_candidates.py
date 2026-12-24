"""Read-only cross-candidate research-work retrieval for shadow verification.

Retrieval proposes pairs for a later skeptical review; scores do not establish a
shared method, result, or independent research team. No LLM or persistence here.
"""

from __future__ import annotations

import math
import re
from collections import Counter, defaultdict

from worker.services.research_identity import canonical_research_work


_WORDS = re.compile(r"[a-z][a-z0-9]+")
_STOP = set("a an and are as at be been by can for from has have how in into is it its of on or our that the their these this to using via was were what when where which while with within we you your".split())


def _terms(text: str) -> list[str]:
    words = [word for word in _WORDS.findall(text.casefold()) if word not in _STOP]
    return words + [a + "_" + b for a, b in zip(words, words[1:])]


def _tfidf(texts: list[str]) -> list[dict[str, float]]:
    counts = [Counter(_terms(text)) for text in texts]
    df = Counter(term for row in counts for term in row)
    n = len(counts)
    vectors = []
    for row in counts:
        vector = {term: (1 + math.log(freq)) * (1 + math.log((n + 1) / (df[term] + 1)))
                  for term, freq in row.items()}
        norm = math.sqrt(sum(value * value for value in vector.values())) or 1.0
        vectors.append({term: value / norm for term, value in vector.items()})
    return vectors


def _cosine_sparse(a: dict[str, float], b: dict[str, float]) -> float:
    if len(a) > len(b):
        a, b = b, a
    return sum(weight * b.get(term, 0.0) for term, weight in a.items())


def _cosine_dense(a: list[float], b: list[float]) -> float:
    if len(a) != len(b) or not a:
        return 0.0
    denominator = math.sqrt(sum(x * x for x in a) * sum(x * x for x in b))
    return sum(x * y for x, y in zip(a, b)) / denominator if denominator else 0.0


def retrieve_research_pairs(posts: list[dict], candidates: list[dict], metadata: dict,
                            *, lexical_top_k: int = 2, semantic_top_k: int = 2,
                            max_pairs: int = 150) -> dict:
    """Union per-work top-k lexical and embedding neighbors across candidates.

    Input posts are frozen records with vectors; metadata is the ``works`` map
    from shadow_research_metadata.py. Shared authors and any candidate cooccurrence
    exclude a pair. Both channels rank only eligible cross-candidate works, so
    in-cluster neighbors cannot consume the retrieval budget.
    """
    if min(lexical_top_k, semantic_top_k, max_pairs) < 0:
        raise ValueError("retrieval limits must be nonnegative")
    meta = metadata.get("works", {})
    memberships: dict[str, set[str]] = defaultdict(set)
    for candidate in candidates:
        for doc_id in candidate.get("doc_ids", []):
            memberships[doc_id].add(str(candidate["id"]))
    works: dict[tuple[str, str], dict] = {}
    for post in sorted(posts, key=lambda p: str(p.get("post_id", ""))):
        work_id = canonical_research_work(post.get("url", ""))
        if not work_id or work_id not in meta or not memberships.get(post.get("post_id")):
            continue
        workspace_id = post.get("workspace_id")
        row = works.setdefault((workspace_id, work_id),
                               {"id": work_id, "workspace_id": workspace_id,
                                "post_ids": set(), "candidate_ids": set(), "representative": post})
        row["post_ids"].add(post["post_id"])
        row["candidate_ids"].update(memberships[post["post_id"]])
        if len(post.get("content", "")) > len(row["representative"].get("content", "")):
            row["representative"] = post
    keys = sorted(works)
    rows = [works[key] for key in keys]
    lexical_texts = []
    for row in rows:
        post = row["representative"]
        title = str(meta[row["id"]].get("title") or post.get("title") or "")
        abstract = str(post.get("content") or "").split("Abstract:", 1)[-1]
        lexical_texts.append((title + " ") * 3 + abstract)
    lexical_vectors = _tfidf(lexical_texts)
    authors = [{" ".join(str(name).casefold().split()) for name in meta[key[1]].get("authors", [])
                if isinstance(name, str) and name.strip()} for key in keys]
    skipped_unknown_authors = sum(not names for names in authors)
    eligible: dict[tuple[int, int], dict] = {}
    excluded_cooccurring = excluded_shared_authors = 0
    for i in range(len(rows)):
        for j in range(i + 1, len(rows)):
            if rows[i]["workspace_id"] != rows[j]["workspace_id"]:
                continue
            if rows[i]["candidate_ids"] & rows[j]["candidate_ids"]:
                excluded_cooccurring += 1
                continue
            if not authors[i] or not authors[j]:
                continue
            if authors[i] & authors[j]:
                excluded_shared_authors += 1
                continue
            p1, p2 = rows[i]["representative"], rows[j]["representative"]
            eligible[i, j] = {"lexical_similarity": _cosine_sparse(lexical_vectors[i], lexical_vectors[j]),
                              "semantic_similarity": _cosine_dense(p1.get("vector") or [], p2.get("vector") or [])}
    ranks: dict[tuple[int, int], dict] = {pair: {} for pair in eligible}
    for i in range(len(rows)):
        neighbors = [(j, eligible[min(i, j), max(i, j)]) for j in range(len(rows))
                     if i != j and (min(i, j), max(i, j)) in eligible]
        for channel in ("lexical", "semantic"):
            score_key = channel + "_similarity"
            ordered = sorted(neighbors, key=lambda item: (-item[1][score_key], keys[item[0]]))
            for rank, (j, _) in enumerate(ordered, 1):
                pair = min(i, j), max(i, j)
                ranks[pair].setdefault(channel, {})[i] = rank
    pool = []
    for (i, j), scores in eligible.items():
        lexical_ranks = [ranks[i, j]["lexical"][i], ranks[i, j]["lexical"][j]]
        semantic_ranks = [ranks[i, j]["semantic"][i], ranks[i, j]["semantic"][j]]
        channels = []
        if lexical_top_k and scores["lexical_similarity"] > 0 and min(lexical_ranks) <= lexical_top_k:
            channels.append("lexical")
        if semantic_top_k and scores["semantic_similarity"] > 0 and min(semantic_ranks) <= semantic_top_k:
            channels.append("semantic")
        if not channels:
            continue
        pool.append({"workspace_id": rows[i]["workspace_id"],
                     "work_ids": [rows[i]["id"], rows[j]["id"]],
                     "post_ids": [sorted(rows[i]["post_ids"]), sorted(rows[j]["post_ids"])],
                     "representative_doc_ids": [rows[i]["representative"]["post_id"],
                                                rows[j]["representative"]["post_id"]],
                     "candidate_ids": [sorted(rows[i]["candidate_ids"]), sorted(rows[j]["candidate_ids"])],
                     "titles": [meta[rows[i]["id"]].get("title"), meta[rows[j]["id"]].get("title")],
                     "retrieved_by": channels, "lexical_ranks": lexical_ranks,
                     "semantic_ranks": semantic_ranks,
                     "lexical_similarity": round(scores["lexical_similarity"], 6),
                     "semantic_similarity": round(scores["semantic_similarity"], 6)})
    # Prefer mutual/high reciprocal ranks, then evidence from both channels.
    def priority(pair: dict) -> tuple:
        active = [pair[channel + "_ranks"] for channel in pair["retrieved_by"]]
        best = min(min(ranks) for ranks in active)
        reciprocal = sum(1 / rank for ranks in active for rank in ranks)
        return (best, -reciprocal, -len(active),
                -max(pair["lexical_similarity"], pair["semantic_similarity"]),
                pair["workspace_id"], pair["work_ids"])

    pool.sort(key=priority)
    selected = []
    selected_ids = set()
    covered = set()
    # Keep at least one good candidate for each reachable work before spending
    # the remaining budget on additional high-ranked pairs.
    for pair in pool:
        if len(selected) >= max_pairs:
            break
        identities = [(pair["workspace_id"], work) for work in pair["work_ids"]]
        if any(identity not in covered for identity in identities):
            selected.append(pair)
            selected_ids.add((pair["workspace_id"], *pair["work_ids"]))
            covered.update(identities)
    for pair in pool:
        if len(selected) >= max_pairs:
            break
        identity = (pair["workspace_id"], *pair["work_ids"])
        if identity not in selected_ids:
            selected.append(pair)
            selected_ids.add(identity)
    return {"version": "research-candidates-v1", "work_count": len(rows),
            "eligible_pair_count": len(eligible), "retrieval_pool_count": len(pool),
            "pair_count": len(selected), "omitted_by_cap": len(pool) - len(selected),
            "work_coverage_before_cap": len({(pair["workspace_id"], w) for pair in pool for w in pair["work_ids"]}),
            "work_coverage_after_cap": len({(pair["workspace_id"], w) for pair in selected for w in pair["work_ids"]}),
            "excluded_cooccurring": excluded_cooccurring,
            "excluded_shared_authors": excluded_shared_authors,
            "skipped_unknown_author_works": skipped_unknown_authors,
            "pairs": selected}
