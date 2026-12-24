from worker.services.research_identity import assess_research_independence


def _ev(doc_id, url):
    return {"doc_id": doc_id, "url": url}


def _doc(doc_id, url, authors=None):
    row = {"id": doc_id, "url": url, "title": doc_id, "published_at": "2026-10-01"}
    if authors is not None:
        row["authors"] = authors
    return row


def test_arxiv_versions_and_delivery_urls_count_as_one_work():
    evidence = [_ev("a", "https://arxiv.org/abs/2610.09470v1"),
                _ev("b", "https://export.arxiv.org/pdf/2610.09470v2.pdf")]
    result = assess_research_independence(evidence, [_doc("a", evidence[0]["url"], ["Ada Chen"]),
                                                     _doc("b", evidence[1]["url"], ["Ada Chen"])])
    assert result["status"] == "insufficient"
    assert result["work_count"] == 1
    assert result["independent_group_count"] == 1
    assert result["reason"] == "distinct_research_works_missing"


def test_shared_authors_join_transitive_dependent_component():
    urls = [f"https://arxiv.org/abs/2610.{n:05d}" for n in (1, 2, 3)]
    authors = [["Ada Chen"], ["Ada Chen", "Bob Lee"], ["Bob Lee"]]
    result = assess_research_independence([_ev(str(i), url) for i, url in enumerate(urls)],
                                           [_doc(str(i), url, authors[i]) for i, url in enumerate(urls)])
    assert result["status"] == "insufficient"
    assert result["work_count"] == 3
    assert result["independent_group_count"] == 1
    assert result["reason"] == "shared_authors"


def test_distinct_complete_author_lists_allow_independence():
    urls = ["https://arxiv.org/abs/2610.00001", "https://arxiv.org/abs/2610.00002"]
    result = assess_research_independence([_ev(str(i), url) for i, url in enumerate(urls)],
                                           [_doc(str(i), url, [name]) for i, (url, name) in
                                            enumerate(zip(urls, ["Ada Chen", "Bob Lee"]))])
    assert result["status"] == "independent"
    assert result["independent_group_count"] == 2


def test_missing_authors_do_not_establish_independence():
    urls = ["https://arxiv.org/abs/2610.00001", "https://arxiv.org/abs/2610.00002"]
    result = assess_research_independence([_ev(str(i), url) for i, url in enumerate(urls)],
                                           [_doc("0", urls[0], ["Ada Chen"]), _doc("1", urls[1])])
    assert result["status"] == "unknown"
    assert result["independent_group_count"] == 1
    assert result["reason"] == "authors_missing"


def test_unresolved_url_does_not_count_as_an_independent_work():
    result = assess_research_independence([_ev("a", "https://arxiv.org/abs/2610.00001"),
                                            _ev("b", "https://example.org/paper")],
                                           [_doc("a", "https://arxiv.org/abs/2610.00001", ["Ada Chen"]),
                                            _doc("b", "https://example.org/paper", ["Bob Lee"])])
    assert result["status"] == "unknown"
    assert result["work_count"] == 1
    assert result["reason"] == "work_identity_unknown"
def test_excluded_bridge_work_does_not_create_independent_teams():
    from worker.services.research_identity import assess_research_independence
    docs=[{'id':'a','url':'https://arxiv.org/abs/2610.00001','authors':['Alice']},
          {'id':'c','url':'https://arxiv.org/abs/2610.00003','authors':['Bob']}]
    result=assess_research_independence([{'doc_id':d['id']} for d in docs],docs,
        known_groups=[['arxiv:2610.00001','arxiv:2610.00002','arxiv:2610.00003']])
    assert result['status']=='insufficient'
    assert result['independent_group_count']==1
    assert result['work_count']==2
    assert result['independent_groups']==[['arxiv:2610.00001','arxiv:2610.00003']]
