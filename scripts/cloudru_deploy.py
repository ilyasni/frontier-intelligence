"""Server-only coordinated deployment. No credentials are emitted."""
import fcntl
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT=Path("/opt/frontier-intelligence")
CTX=ROOT/"tmp/cloudru-deploy"
DATA=ROOT/"tmp/cloudru-migration-data"
BACKUP=ROOT/"tmp/cloudru-rollback-20261114"
RUNNER=ROOT/"tmp/cloudru-embedding-eval/run_migration_stage.py"
SERVICES=("worker","admin","mcp")

def validate_consumer_env(config):
    expected={"EMBEDDINGS_PROVIDER":"cloudru","GIGACHAT_EMBEDDINGS_MODEL":"ai-sage/Giga-Embeddings-instruct-480M","EMBED_DIM":"1024","QDRANT_COLLECTION_ALIAS":"frontier_docs_active","QDRANT_TRENDS_COLLECTION_ALIAS":"trend_clusters_active"}
    for service in SERVICES:
        env=config["services"][service]["environment"]
        if any(str(env.get(key))!=value for key,value in expected.items()) or not env.get("CLOUDRU_EMBEDDINGS_API_KEY"):
            raise RuntimeError("Invalid embedding configuration for "+service)

def run(args):
    subprocess.run(args,cwd=ROOT,check=True)

def compose(*args):
    # Source the canonical profile list; arguments stay separate from shell code.
    run(["bash","-c",'. scripts/compose-profiles.sh; exec docker compose "$@"',"cloudru",*args])

def stage(name):run(["python3",str(RUNNER),name])

def frozen():
    for service in SERVICES:
        state=subprocess.check_output(["docker","inspect","--format","{{.State.Running}}","frontier-intelligence-"+service+"-1"],text=True).strip()
        if state!="false":raise RuntimeError("Service must be stopped: "+service)

def atomic_write(path, data, mode):
    temp=path.with_name(path.name+".cloudru-tmp")
    fd=os.open(temp,os.O_WRONLY|os.O_CREAT|os.O_EXCL,mode)
    try:
        with os.fdopen(fd,"wb") as stream:stream.write(data);stream.flush();os.fsync(stream.fileno())
        os.chmod(temp,mode);os.replace(temp,path)
    finally:
        if temp.exists():temp.unlink()

def health(port,path):
    for _ in range(60):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}",timeout=3) as response:
                if response.status==200:return
        except (OSError,TimeoutError):pass
        time.sleep(2)
    raise RuntimeError("Service health timeout: "+str(port))

def restore(images, files):
    compose("stop","-t","60",*SERVICES)
    stage("cutover_rollback")
    for relative in files:
        path=ROOT/relative;original=BACKUP/relative
        if original.exists():shutil.copy2(original,path)
        elif relative=="worker/cloudru_embeddings.py":path.unlink(missing_ok=True)
        else:raise RuntimeError("Missing rollback file")
    atomic_write(ROOT/".env",(BACKUP/"environment").read_bytes(),0o600)
    for service,info in images.items():run(["docker","tag",info["original"],"frontier-intelligence-"+service+":latest"])
    compose("up","-d","--no-deps","--no-build","--force-recreate",*SERVICES)
    health(8100,"/healthz");health(8101,"/api/health")
    print("Original model, aliases and services restored",flush=True)

def main(action):
    if action=="freeze":
        compose("stop","-t","120","worker","admin")
        print("Writers stopped; ingestion and old search remain available",flush=True)
        return
    images=json.loads((CTX/"images.json").read_text())
    manifest=json.loads((CTX/"manifest.json").read_text())
    files=list(manifest)
    with (DATA/"migration.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if action=="rollback":
            if (DATA/"writes-started.json").exists():raise RuntimeError("New writes may exist; rollback requires explicit delta reconciliation")
            restore(images,files);return
        if action=="start-writers":
            validation=json.loads((DATA/"cutover-validation.json").read_text())
            if validation.get("coverage")!="exact":raise RuntimeError("Missing exact validation")
            acceptance=json.loads((DATA/"search-acceptance.json").read_text())
            if len(acceptance)!=12 or any(item["hits"]<1 for item in acceptance if item["tool"]=="search_frontier"):
                raise RuntimeError("Missing production search acceptance")
            (DATA/"writes-started.json").write_text(json.dumps({"started_at":time.time(),"targets":validation["targets"]}))
            compose("up","-d","--no-deps","--no-build","--force-recreate","worker","admin")
            health(8101,"/api/health")
            print("New worker and admin started",flush=True);return
        if action!="switch":raise RuntimeError("Unsupported action")
        compose("stop","-t","60","mcp")
        try:
            frozen()
            head=subprocess.check_output(["git","rev-parse","HEAD"],cwd=ROOT,text=True).strip()
            if head!="f1985319e8a8dfad7c3e6c1989988b2c7ef478e1":raise RuntimeError("Production checkout changed; reconcile before deployment")
            for relative,digest in manifest.items():
                if hashlib.sha256((CTX/relative).read_bytes()).hexdigest()!=digest:raise RuntimeError("Payload hash mismatch")
            status=subprocess.check_output(["git","status","--porcelain","--",*files],cwd=ROOT,text=True)
            if status.strip():raise RuntimeError("Scoped production files have concurrent changes")
            for service,info in images.items():
                actual=subprocess.check_output(["docker","inspect","--format","{{.Image}}","frontier-intelligence-"+service+"-1"],text=True).strip()
                if actual!=info["original"]:raise RuntimeError("Live image changed")
            stage("cutover_check")
            BACKUP.mkdir(mode=0o700)
            atomic_write(BACKUP/"environment",(ROOT/".env").read_bytes(),0o600)
            for relative in files:
                path=ROOT/relative
                if path.exists():
                    (BACKUP/relative).parent.mkdir(parents=True,exist_ok=True)
                    shutil.copy2(path,BACKUP/relative)
        except BaseException:
            compose("start","mcp")
            health(8100,"/healthz")
            raise
        try:
            for relative in files:shutil.copy2(CTX/relative,ROOT/relative)
            updates={"EMBEDDINGS_PROVIDER":"cloudru","GIGACHAT_EMBEDDINGS_MODEL":"ai-sage/Giga-Embeddings-instruct-480M","EMBED_DIM":"1024","GIGACHAT_PROXY_EMBEDDINGS_MODEL":"EmbeddingsGigaR"}
            lines=(ROOT/".env").read_text().splitlines()
            lines=[line for line in lines if line.split("=",1)[0] not in updates]
            lines.extend(key+"="+value for key,value in updates.items())
            atomic_write(ROOT/".env",("\n".join(lines)+"\n").encode(),0o600)
            compose("config","--quiet")
            config=json.loads(subprocess.check_output(["bash","-c",'. scripts/compose-profiles.sh; docker compose config --format json'],cwd=ROOT,text=True))
            validate_consumer_env(config)
            for service,info in images.items():run(["docker","tag",info["target_id"],"frontier-intelligence-"+service+":latest"])
            stage("cutover_apply")
            compose("up","-d","--no-deps","--no-build","--force-recreate","mcp")
            health(8100,"/healthz")
            print("Paired aliases switched; new MCP healthy; writers remain stopped",flush=True)
        except BaseException:
            restore(images,files)
            raise

if __name__=="__main__":main(sys.argv[1])
