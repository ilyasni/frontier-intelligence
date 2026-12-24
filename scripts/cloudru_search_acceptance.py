"""Exercise real production search without generating synthetic source documents."""
import json
import urllib.request
from pathlib import Path

MODEL="ai-sage/Giga-Embeddings-instruct-480M"
QUERIES={"disruption":"Технологические изменения и новые рынки","ai_trends":"Применение искусственного интеллекта в бизнесе","ai_research":"Обучение языковых моделей и reasoning","ai_products_media":"Новые инструменты искусственного интеллекта","design":"Дизайн интерфейсов и пользовательский опыт","auto_hmi":"Экран на лобовом стекле автомобиля"}

def main():
    results=[]
    for workspace,query in QUERIES.items():
        for tool in ("search_frontier","search_trend_clusters"):
            body={"query":query,"workspace":workspace,"limit":3}
            if tool=="search_frontier":body["synthesize"]=False
            else:body["pipeline"]=None
            req=urllib.request.Request("http://127.0.0.1:8100/tools/"+tool,data=json.dumps(body).encode(),headers={"Content-Type":"application/json"})
            with urllib.request.urlopen(req,timeout=180) as response:data=json.load(response)
            hits=data["results"]
            if tool=="search_frontier" and not hits:raise RuntimeError("Empty document search: "+workspace)
            for hit in hits:
                payload=hit["payload"]
                if payload.get("workspace_id")!=workspace:raise RuntimeError("Cross-workspace search leak")
                if payload.get("embedding_version")!=MODEL:raise RuntimeError("Unexpected search model")
            result={"tool":tool,"workspace":workspace,"hits":len(hits),"ids":[str(hit["id"]) for hit in hits]}
            results.append(result);print(json.dumps(result),flush=True)
    Path("/opt/frontier-intelligence/tmp/cloudru-migration-data/search-acceptance.json").write_text(json.dumps(results))

if __name__=="__main__":main()
