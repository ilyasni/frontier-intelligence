from worker.services.research_candidates import retrieve_research_pairs
from scripts.shadow_research_candidates import build
import json


def _post(n, title, content, vector, *, version="v1"):
    return {"post_id": f"doc-{n}", "workspace_id": "design", "url": f"https://arxiv.org/abs/2610.{n:05d}{version}",
            "title": title, "content": content, "vector": vector}


def _metadata(*ids, shared=False):
    return {"works": {f"arxiv:2610.{n:05d}": {"authors": ["Shared Author" if shared else f"Author {n}"]}
                      for n in ids}}


def _candidates(*posts):
    return [{"id": f"c-{p['post_id']}", "workspace_id": "design", "doc_ids": [p["post_id"]]}
            for p in posts]


def test_lexical_recovers_pair_with_weak_semantic_similarity():
    posts = [_post(1, "Qualitative AI interviews", "follow up interview questions", [1, 0]),
             _post(2, "AI interview methods", "interview follow up evidence", [0, 1]),
             _post(3, "Autonomous vehicle sensors", "road perception", [1, 0])]
    result = retrieve_research_pairs(posts, _candidates(*posts), _metadata(1, 2, 3),
                                      lexical_top_k=1, semantic_top_k=0)
    pair = next(p for p in result["pairs"] if p["work_ids"] == ["arxiv:2610.00001", "arxiv:2610.00002"])
    assert "lexical" in pair["retrieved_by"]
    assert pair["lexical_ranks"] == [1, 1]
    assert pair["semantic_similarity"] == 0.0


def test_cooccurrence_and_author_overlap_are_excluded():
    posts = [_post(1, "same method", "same method", [1, 0]),
             _post(2, "same method", "same method", [1, 0]),
             _post(3, "same method", "same method", [1, 0])]
    candidates = [{"id": "one", "workspace_id": "design", "doc_ids": ["doc-1", "doc-2"]},
                  {"id": "two", "workspace_id": "design", "doc_ids": ["doc-3"]}]
    metadata = _metadata(1, 2, 3)
    metadata["works"]["arxiv:2610.00003"]["authors"] = ["Author 1", "Author 2"]
    result = retrieve_research_pairs(posts, candidates, metadata)
    assert result["pairs"] == []
    assert result["excluded_cooccurring"] == 1
    assert result["excluded_shared_authors"] == 2


def test_duplicate_versions_are_one_work_and_cap_is_reported():
    posts = [_post(1, "one common method", "shared task", [1, 0]),
             _post(1, "one common method", "shared task", [1, 0], version="v2"),
             _post(2, "two common method", "shared task", [0.9, 0.1]),
             _post(3, "three common method", "shared task", [0.8, 0.2]),
             _post(4, "four common method", "shared task", [0.7, 0.3])]
    posts[1]["post_id"] = "doc-1b"
    result = retrieve_research_pairs(posts, _candidates(*posts), _metadata(1, 2, 3, 4),
                                      lexical_top_k=2, semantic_top_k=2, max_pairs=2)
    assert result["work_count"] == 4
    assert result["pair_count"] == 2
    assert result["omitted_by_cap"] > 0
    assert all(a != b for a, b in (pair["work_ids"] for pair in result["pairs"]))


def test_same_paper_in_two_workspaces_keeps_both_pairs_and_unique_candidate_ids(tmp_path):
    posts = [_post(1, "shared work", "common method", [1, 0]),
             _post(2, "design companion", "common method", [0.9, 0.1]),
             _post(1, "shared work", "common method", [1, 0]),
             _post(3, "AI companion", "common method", [0.9, 0.1])]
    posts[2]["workspace_id"] = posts[3]["workspace_id"] = "ai_trends"
    posts[2]["post_id"] = "ai-doc-1"
    posts[3]["post_id"] = "ai-doc-3"
    candidates = _candidates(*posts)
    for candidate, post in zip(candidates, posts):
        candidate["workspace_id"] = post["workspace_id"]
    metadata = _metadata(1, 2, 3)
    result = retrieve_research_pairs(posts, candidates, metadata)
    assert result["work_count"] == 4
    assert result["pair_count"] == 2
    assert {pair["workspace_id"] for pair in result["pairs"]} == {"design", "ai_trends"}
    assert result["work_coverage_after_cap"] == 4

    def save(name, value):
        path = tmp_path / name
        path.write_text(json.dumps(value), encoding="utf-8")
        return path

    snapshot = build(save("metrics.json", {"posts": posts}),
                     save("snapshot.json", {"asof": "2026-10-23T00:00:00+00:00", "posts": [], "candidates": candidates}),
                     save("metadata.json", metadata), tmp_path / "extra.json")
    assert len({candidate["id"] for candidate in snapshot["candidates"]}) == 2
    assert {candidate["workspace_id"] for candidate in snapshot["candidates"]} == {"design", "ai_trends"}


def test_generated_candidate_keeps_all_versions_for_contradiction_scan(tmp_path):
    posts = [_post(1, "original", "method before correction", [1, 0]),
             _post(1, "corrected", "method with important correction", [1, 0], version="v2"),
             _post(2, "second team", "similar method", [0.9, 0.1])]
    posts[1]["post_id"] = "doc-1-v2"
    candidates = _candidates(posts[0], posts[2])

    def save(name, value):
        path = tmp_path / name
        path.write_text(json.dumps(value), encoding="utf-8")
        return path

    snapshot = build(save("metrics.json", {"posts": posts}),
                     save("snapshot.json", {"asof": "2026-10-23T00:00:00+00:00", "posts": [], "candidates": candidates}),
                     save("metadata.json", _metadata(1, 2)), tmp_path / "extra.json")
    assert len(snapshot["candidates"]) == 1
    assert set(snapshot["candidates"][0]["doc_ids"]) == {"doc-1", "doc-1-v2", "doc-2"}
