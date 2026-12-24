from pathlib import Path
import json,os,time,uuid,subprocess,tempfile,unittest
from datetime import datetime,timezone,timedelta
from urllib.request import urlopen,Request
import yaml

ROOT = Path(__file__).resolve().parents[1]

@unittest.skipUnless(os.getenv("RUN_NTFY_INTEGRATION") == "1", "локальный Docker по запросу")
class DirectDelivery(unittest.TestCase):
    def test_critical_without_admin(self):
        def docker(*args):
            return subprocess.check_output(["docker",*args],text=True,encoding="utf-8").strip()

        def wait(read):
            deadline=time.monotonic()+25
            while time.monotonic()<deadline:
                try:
                    result=read()
                    if result:
                        return result
                except OSError:
                    pass
                time.sleep(.25)
            self.fail("Локальная цепочка Alertmanager → ntfy не дала ожидаемого результата")

        prefix="frontier-push-"+uuid.uuid4().hex[:9]
        ntfy,am=prefix+"-ntfy",prefix+"-am"
        with tempfile.TemporaryDirectory() as tmp:
            docker("network","create",prefix)
            try:
                docker("run","--pull=never","-d","--name",ntfy,"--network",prefix,
                       "-p","127.0.0.1::80","binwiederhier/ntfy:v2.28.0","serve")
                ntfy_url="http://"+docker("port",ntfy,"80")
                wait(lambda: urlopen(ntfy_url+"/v1/health",timeout=2).read())
                config=yaml.safe_load((ROOT/"prometheus/alertmanager.yml").read_text(encoding="utf-8"))
                config["route"].update(group_wait="1s",group_interval="1s")
                direct=next(r for r in config["receivers"] if r["name"]=="ntfy-direct")["webhook_configs"][0]
                direct["url"]=direct["url"].replace("__NTFY_URL__",f"http://{ntfy}/home-network")
                del direct["http_config"]["authorization"]
                local=Path(tmp)/"alerts.yml"
                local.write_text(yaml.safe_dump(config,allow_unicode=True),encoding="utf-8")
                docker("run","--pull=never","-d","--name",am,"--network",prefix,
                       "-p","127.0.0.1::9093","-v",f"{local}:/test.yml:ro",
                       "prom/alertmanager:v0.33.1","--config.file=/test.yml","--cluster.listen-address=")
                am_url="http://"+docker("port",am,"9093")
                wait(lambda:urlopen(am_url+"/-/ready",timeout=2).read())
                now=datetime.now(timezone.utc)
                event={"labels":{"alertname":"DiskTest","severity":"critical","service":"storage","job":"qdrant"},
                       "annotations":{"summary":"Диск заполнен","action":"Проверьте свободное место"},
                       "startsAt":(now-timedelta(minutes=1)).isoformat()}
                for closed in (False,True):
                    event["endsAt"]=(now+timedelta(seconds=-1 if closed else 90)).isoformat()
                    urlopen(Request(am_url+"/api/v2/alerts",json.dumps([event]).encode(),
                                    {"Content-Type":"application/json"}),timeout=3).read()
                    def receipt():
                        lines=urlopen(ntfy_url+"/home-network/json?poll=1&since=all",timeout=2).read().splitlines()
                        return next((r for r in map(json.loads,lines) if r.get("priority")== (2 if closed else 5)),None)
                    item=wait(receipt)
                    self.assertIn("Frontier",item["title"])
                    if closed:
                        self.assertIn("Действий не требуется",item["message"])
                        self.assertNotIn("Проверьте свободное место",item["message"])
                    else:
                        self.assertIn("Диск заполнен",item["message"])
                        self.assertIn("qdrant",item["message"])
                        self.assertIn("Проверьте свободное место",item["message"])
                # Усечённое восстановление может скрывать активную тревогу. Проверяем
                # ограничение ntfy в байтах на максимально широких UTF-8 символах.
                long_text = "🟠" * 500
                headers = {key: spec["values"][0].encode("utf-8")
                           for key, spec in direct["http_config"]["http_headers"].items()}
                body = {"status": "firing", "truncatedAlerts": 5,
                        "commonLabels": {"alertname": "FrontierTest"},
                        "alerts": [{"status": "firing", "labels": {"stream": long_text},
                                    "annotations": {"summary": long_text, "action": long_text}}] * 3}
                for status in ("firing", "resolved"):
                    body["status"] = status
                    for alert in body["alerts"]:
                        alert["status"] = status
                    req = Request(ntfy_url + "/home-network?template=yes", json.dumps(body).encode(),
                                  {**headers, "Content-Type": "application/json"})
                    rendered = json.load(urlopen(req, timeout=3))
                    self.assertEqual(rendered["priority"], 5)
                    self.assertLess(len(rendered["message"].encode()), 4096)
                    self.assertIn("Откройте", rendered["message"])
            finally:
                for name in (am,ntfy):
                    subprocess.run(["docker","rm","-f",name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
                docker("network","rm",prefix)
