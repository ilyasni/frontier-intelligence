"""Durable paid-request ledger. Ambiguous requests require explicit reconciliation."""
import json
import numpy as np

class MigrationLedger:
    def __init__(self, db):
        self.db=db
        db.execute("CREATE TABLE IF NOT EXISTS embeddings (fingerprint TEXT PRIMARY KEY, state TEXT NOT NULL, vector BLOB)")
        db.execute("CREATE TABLE IF NOT EXISTS receipts (id INTEGER PRIMARY KEY, fingerprints TEXT, tokens INTEGER)")
        db.execute("CREATE TABLE IF NOT EXISTS unknown_reserves (id INTEGER PRIMARY KEY, fingerprints TEXT, max_tokens INTEGER, reason TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP)")
        db.commit()

    def claim(self, items):
        pending=[]
        with self.db:
            for fingerprint,content in items:
                row=self.db.execute("SELECT state FROM embeddings WHERE fingerprint=?",(fingerprint,)).fetchone()
                if row and row[0]!="done": raise RuntimeError("Ambiguous paid request; automatic replay disabled")
                if row: continue
                self.db.execute("INSERT INTO embeddings VALUES(?, 'pending', NULL)",(fingerprint,))
                pending.append((fingerprint,content))
        return pending

    def finish(self, fingerprints, vectors, tokens):
        if len(fingerprints)!=len(vectors):raise ValueError("Incomplete batch")
        with self.db:
            for fingerprint,vector in zip(fingerprints,vectors):
                changed=self.db.execute("UPDATE embeddings SET state='done', vector=? WHERE fingerprint=? AND state='pending'",(np.asarray(vector,dtype='<f4').tobytes(),fingerprint)).rowcount
                if changed!=1: raise RuntimeError("Paid batch was already completed or not claimed")
            self.db.execute("INSERT INTO receipts(fingerprints,tokens) VALUES(?,?)",(json.dumps(fingerprints),tokens))

    def tokens(self):
        return self.db.execute("SELECT coalesce(sum(tokens),0) FROM receipts").fetchone()[0]

    def budget_tokens(self):
        return self.tokens()+self.db.execute("SELECT coalesce(sum(max_tokens),0) FROM unknown_reserves").fetchone()[0]

    def reserve_unknown_retry(self, items, *, reason):
        """Explicit operator reconciliation only; never invoked by the API retry path."""
        keys=[key for key,_ in items]
        if not reason.strip() or not keys or len(set(keys))!=len(keys):raise ValueError("Explicit unique reconciliation scope required")
        upper=sum(len(content.encode())+64 for _,content in items)
        with self.db:
            for key in keys:
                row=self.db.execute("SELECT state FROM embeddings WHERE fingerprint=?",(key,)).fetchone()
                if row!=("pending",):raise RuntimeError("Reconciliation scope is not pending")
            self.db.execute("INSERT INTO unknown_reserves(fingerprints,max_tokens,reason) VALUES(?,?,?)",(json.dumps(keys),upper,reason))
            self.db.executemany("DELETE FROM embeddings WHERE fingerprint=? AND state='pending'",[(key,) for key in keys])


def migration_lock(root):
    """One inventory/embed/upload writer, including across separate containers."""
    import fcntl
    handle=(root/"migration.lock").open("a")
    try: fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        raise RuntimeError("Another migration stage is running")
    return handle


def trend_member_ids(payload, explainability):
    subgroup=(explainability or {}).get("subgroup") or {}
    representatives=subgroup.get("artifact_embedding_post_ids")
    if representatives is not None:
        ids=list(representatives.values())
        if not ids or any(pid not in payload.get("doc_ids",[]) for pid in ids):
            raise ValueError("Trend artifact membership mismatch")
        return ids
    if "raw_doc_count" in payload:
        raise ValueError("Artifact trend has no representative mapping")
    ids=payload.get("doc_ids",[])
    if not ids:raise ValueError("Trend has no member documents")
    return ids


def normalized_centroid(vectors):
    matrix=np.asarray(vectors,dtype=float)
    norms=np.linalg.norm(matrix,axis=1)
    if not np.isfinite(matrix).all() or (norms==0).any():raise ValueError("Invalid centroid inputs")
    return (matrix/norms[:,None]).mean(axis=0).tolist()


def quarantine_matches(plan, point_id, payload):
    entry=plan.get(str(point_id))
    if entry is None:return False
    if entry.get("workspace")!=payload.get("workspace_id") or entry.get("cluster")!=payload.get("cluster_id"):
        raise ValueError("Quarantine scope changed; explicit reconciliation required")
    return True
