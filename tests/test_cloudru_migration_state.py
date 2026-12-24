import sqlite3
import unittest
from scripts.cloudru_migration_state import MigrationLedger, trend_member_ids, normalized_centroid, quarantine_matches

class LedgerTests(unittest.TestCase):
    def test_reconciliation_preserves_unknown_charge_in_budget(self):
        db=sqlite3.connect(":memory:");ledger=MigrationLedger(db)
        ledger.claim([("a","text")])
        ledger.reserve_unknown_retry([("a","text")],reason="operator accepted bounded retry after connection loss")
        self.assertEqual(ledger.tokens(),0)
        self.assertEqual(ledger.budget_tokens(),68)
        self.assertEqual(ledger.claim([("a","text")]),[("a","text")])
        ledger.finish(["a"],[[1.0]*1024],5)
        self.assertEqual(ledger.budget_tokens(),73)
        with self.assertRaises(RuntimeError):ledger.reserve_unknown_retry([("a","text")],reason="must not reset completed vector")
        self.assertEqual(ledger.tokens(),5)

    def test_quarantine_is_scoped_to_exact_point_and_workspace(self):
        plan={"point":{"workspace":"design","cluster":"trend:one"}}
        self.assertTrue(quarantine_matches(plan,"point",{"workspace_id":"design","cluster_id":"trend:one"}))
        self.assertFalse(quarantine_matches(plan,"other",{"workspace_id":"design","cluster_id":"trend:one"}))
        with self.assertRaises(ValueError):quarantine_matches(plan,"point",{"workspace_id":"auto_hmi","cluster_id":"trend:one"})

    def test_artifact_duplicates_do_not_change_centroid_membership(self):
        payload={"doc_ids":["full","independent","teaser"],"raw_doc_count":3}
        explanation={"subgroup":{"artifact_embedding_post_ids":{"full":"full","independent":"independent"}}}
        self.assertEqual(trend_member_ids(payload,explanation),["full","independent"])
        with self.assertRaises(ValueError):trend_member_ids(payload,{})

    def test_centroid_matches_qdrant_normalization(self):
        self.assertEqual(normalized_centroid([[2.0,0.0],[0.0,1.0]]),[0.5,0.5])

    def test_interrupted_request_is_not_replayed(self):
        db=sqlite3.connect(":memory:")
        ledger=MigrationLedger(db)
        ledger.claim([("a","text")])
        with self.assertRaises(RuntimeError): ledger.claim([("a","text")])

    def test_completed_vector_reused_and_cost_recorded_once(self):
        db=sqlite3.connect(":memory:")
        ledger=MigrationLedger(db)
        ledger.claim([("a","text")]);ledger.finish(["a"],[[1.0]*1024],10)
        self.assertEqual(ledger.claim([("a","text")]),[])
        self.assertEqual(ledger.tokens(),10)
        with self.assertRaises(RuntimeError):ledger.finish(["a"],[[1.0]*1024],10)
        self.assertEqual(ledger.tokens(),10)

if __name__=="__main__": unittest.main()
