"""Explicit bounded reconciliation after inspecting an ambiguous API failure."""
import argparse
import json
import sqlite3
from pathlib import Path
from scripts.cloudru_migration_state import MigrationLedger,migration_lock

def main(args):
    if not args.accept_possible_charge:raise RuntimeError("Explicit acceptance of possible prior charge required")
    root=Path("/migration");lock=migration_lock(root)
    db=sqlite3.connect(root/"inventory.sqlite");ledger=MigrationLedger(db)
    items=db.execute("SELECT d.fingerprint,d.content FROM docs d JOIN embeddings e USING(fingerprint) WHERE e.state='pending' GROUP BY d.fingerprint").fetchall()
    pending=db.execute("SELECT count(*) FROM embeddings WHERE state='pending'").fetchone()[0]
    if pending!=args.expected_pending or len(items)!=pending:raise RuntimeError("Pending scope changed")
    upper=sum(len(content.encode())+64 for _,content in items)
    if upper*3.32/1e6>args.max_unknown_rub:raise RuntimeError("Unknown charge exceeds accepted ceiling")
    ledger.reserve_unknown_retry(items,reason=args.reason)
    result={"reconciled_inputs":len(items),"unknown_charge_upper_rub":upper*3.32/1e6,"confirmed_tokens":ledger.tokens(),"budget_tokens_including_unknown":ledger.budget_tokens()}
    (root/"unknown-reconciliation.json").write_text(json.dumps(result));print(json.dumps(result),flush=True)
    db.close()

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("--accept-possible-charge",action="store_true");p.add_argument("--expected-pending",type=int,required=True);p.add_argument("--max-unknown-rub",type=float,required=True);p.add_argument("--reason",required=True)
    main(p.parse_args())
