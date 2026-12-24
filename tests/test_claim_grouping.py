"""Контракт группировки: короткие ссылки не меняют evidence и не смешивают типы."""
import asyncio
import pytest
from worker.services.claim_grouping import group_observations


def test_groups_are_isolated_by_kind_and_research_axis():
    rows=[{'id':'a'*20,'kind':'practice'}, {'id':'b'*20,'kind':'product'},
          {'id':'c'*20,'kind':'research','research_axis':'question'},
          {'id':'d'*20,'kind':'research','research_axis':'method'}]
    calls=[]
    async def chat(client,system,payload,budget):
        calls.append(payload)
        assert len({o['kind'] for o in payload['observations']})==1
        return {'claims':[{'kind':payload['observations'][0]['kind'],'before':'',
                 'after':'a specific question','scope':'task',
                 'observation_ids':[o['id'] for o in payload['observations']]}],
                 'discarded_observations':[]}
    result=asyncio.run(group_observations(rows,None,chat,workspace_id='design',prompt='group'))
    assert len(calls)==4
    assert {i for c in result['claims'] for i in c['observation_ids']}=={r['id'] for r in rows}
    assert {c.get('research_relation') for c in result['claims'] if c['kind']=='research'}=={'question_convergence','method_convergence'}


def test_aliases_do_not_fuzzily_resolve_unknown_ids():
    async def chat(*args):
        return {'claims':[{'kind':'practice','observation_ids':['o99']}],'discarded_observations':[]}
    with pytest.raises(ValueError,match='unknown_group_reference'):
        asyncio.run(group_observations([{'id':'a'*20,'kind':'practice'}],None,chat,workspace_id='d',prompt='group'))


def test_shared_question_keeps_two_distinct_methods_as_independent_support():
    rows=[{'id':'a'*20,'kind':'research','research_axis':'question','originator':'paper-a'},
          {'id':'b'*20,'kind':'research','research_axis':'question','originator':'paper-b'}]
    async def chat(client,system,payload,budget):
        return {'claims':[{'kind':'research','before':'','after':'Does task completion preserve user constraints?',
                 'scope':'agent evaluation','observation_ids':['o1','o2']}],'discarded_observations':[]}
    result=asyncio.run(group_observations(rows,None,chat,workspace_id='d',prompt='group'))
    assert result['claims'][0]['observation_ids']==['a'*20,'b'*20]
    assert result['claims'][0]['research_relation']=='question_convergence'


def test_large_partition_uses_bounded_response_budget_without_dropping_evidence():
    rows=[{'id':str(i),'kind':'research','research_axis':'question'} for i in range(240)]
    async def chat(client,system,payload,budget):
        assert budget<=16000
        assert len(payload['observations'])==240
        return {'claims':[{'kind':'research','observation_ids':[o['id'] for o in payload['observations']]}]}
    result=asyncio.run(group_observations(rows,None,chat,workspace_id='d',prompt='group'))
    assert len(result['claims'][0]['observation_ids'])==240


def test_group_kind_comes_from_isolated_evidence_not_redundant_model_label():
    rows=[{'id':'a','kind':'research','research_axis':'method'}]
    async def chat(*args):
        return {'claims':[{'kind':'method','observation_ids':['o1']}],'discarded_observations':[]}
    result=asyncio.run(group_observations(rows,None,chat,workspace_id='d',prompt='group'))
    assert result['claims'][0]['kind']=='research'
    assert result['claims'][0]['research_relation']=='method_convergence'
    assert result['claims'][0]['observation_ids']==['a']
