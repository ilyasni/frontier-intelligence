import unittest
from datetime import datetime, timezone
from worker.services.semantic_clustering import ClusterPost,_components_py,_components_np,_semantic_identity

def post(i,w):
 return ClusterPost(i,w,'source','text',datetime(2026,3,30,tzinfo=timezone.utc),1.,1.,['topic'],'same title','https://example.test',[1.,0.])
class WorkspaceIsolation(unittest.TestCase):
 def test_python_separates_workspaces(self):
  groups=_components_py([post('a','one'),post('b','two'),post('c','one')],.9,24)
  self.assertEqual({frozenset(p.post_id for p in g) for g in groups},{frozenset(['a','c']),frozenset(['b'])})
 def test_numpy_separates_workspaces(self):
  groups=_components_np([post('a','one'),post('b','two'),post('c','one')],.9,24)
  self.assertEqual({frozenset(p.post_id for p in g) for g in groups},{frozenset(['a','c']),frozenset(['b'])})
 def test_identity_rejects_foreign_workspace(self):
  p=post('a','one')
  old={'id':'foreign','workspace_id':'two','cluster_key':'foreign','title':p.title,'top_concepts':['topic'],'doc_ids':['a']}
  _,existing,related=_semantic_identity([p],p,['topic'],[old])
  self.assertIsNone(existing);self.assertEqual(related,[])
class LegacyWorkspaceIsolation(unittest.IsolatedAsyncioTestCase):
 async def test_mixed_legacy_row_is_excluded_with_its_evidence(self):
  from unittest.mock import AsyncMock,patch
  from worker.services import semantic_clustering as m
  rows=[{'id':'legacy','workspace_id':'one','doc_ids':['a','b'],'evidence':[{'post_id':'b'}]}]
  posts=[post('a','one'),post('b','two')]
  with patch.object(m,'_existing',AsyncMock(return_value=rows)),patch.object(m,'_rows',AsyncMock(return_value=[{'id':p.post_id,'workspace_id':p.workspace_id} for p in posts])),patch.object(m,'_posts_from_docs',return_value=posts):
   result=await m._load_semantic_state(None,None,{'semantic_cluster_archive_hours':24},AsyncMock())
   self.assertEqual(result,[])
if __name__=='__main__':unittest.main()
