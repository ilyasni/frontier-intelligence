#!/usr/bin/env python3
"""Копия образа с вычищенным Config.Env: слои побитно те же, меняется только список переменных.

    python3 scripts/strip_image_env.py SRC_IMAGE DST_TAG --keep NAME[,NAME...]

Оставляет в Config.Env (и в legacy container_config.Env) только имена из --keep; всё остальное
выбрасывает. CMD, ENTRYPOINT, WORKDIR, HEALTHCHECK, EXPOSE, LABEL и история не меняются.
Значения переменных не печатаются. Временный tar пишется с umask 077 и удаляется.

Зачем (2026-09-30): в образы через `docker commit` запеклось окружение из .env со всеми секретами
(см. scripts/check_image_env.py). Пересборка всех сервисов тянула бы сеть и новые версии
зависимостей; здесь меняется ровно одна вещь — окружение образа.

Грабли: `docker load` сам делает копию потомком (Parent) существующего образа с тем же префиксом
слоёв — то есть старого грязного промежуточного, и удалить его, пока жива копия, нельзя (поля
parent в конфиге при этом нет). Чтобы вычистить и предков: `docker save` копии, остановить
контейнер, `docker rmi` копии и грязных предков, `docker load` обратно — предков уже нет, и Parent
пустой. Так сделано 2026-09-30 для 7 сервисов (простой ~85 с).
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import subprocess
import sys
import tarfile
import tempfile


def docker(*args: str, capture: bool = True) -> str:
    proc = subprocess.run(["docker", *args], capture_output=capture, text=True)
    if proc.returncode != 0:
        raise SystemExit(f"docker {args[0]} failed: {(proc.stderr or '').strip()[:300]}")
    return proc.stdout if capture else ""


def filter_env(env: list[str] | None, keep: set[str]) -> tuple[list[str] | None, list[str]]:
    if env is None:
        return None, []
    kept, dropped = [], []
    for item in env:
        name = item.split("=", 1)[0]
        (kept if name in keep else dropped).append(item if name in keep else name)
    return kept, dropped


def inspect(image: str) -> dict:
    return json.loads(docker("image", "inspect", image))[0]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("src")
    ap.add_argument("dst")
    ap.add_argument("--keep", required=True, help="имена переменных через запятую")
    args = ap.parse_args()
    keep = {n.strip() for n in args.keep.split(",") if n.strip()}

    before = inspect(args.src)
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="strip-env-") as tmp:
        src_tar = os.path.join(tmp, "src.tar")
        dst_tar = os.path.join(tmp, "dst.tar")
        docker("save", "-o", src_tar, args.src)
        with tarfile.open(src_tar) as src:
            manifest = json.load(src.extractfile("manifest.json"))
            if len(manifest) != 1:
                raise SystemExit(f"ожидался один образ в save, получено {len(manifest)}")
            entry = manifest[0]
            config = json.load(src.extractfile(entry["Config"]))
            config["config"]["Env"], dropped = filter_env(config["config"].get("Env"), keep)
            if isinstance(config.get("container_config"), dict):
                config["container_config"]["Env"], _ = filter_env(config["container_config"].get("Env"), keep)
            new_config = json.dumps(config, separators=(",", ":")).encode()
            digest = hashlib.sha256(new_config).hexdigest()
            new_manifest = [{"Config": f"{digest}.json", "RepoTags": [args.dst], "Layers": entry["Layers"]}]

            skip = {"manifest.json", "index.json", "oci-layout", "repositories", entry["Config"]}
            with tarfile.open(dst_tar, "w") as dst:
                for member in src.getmembers():
                    if member.name in skip:
                        continue
                    dst.addfile(member, src.extractfile(member) if member.isfile() else None)
                for name, data in ((f"{digest}.json", new_config),
                                   ("manifest.json", json.dumps(new_manifest).encode())):
                    info = tarfile.TarInfo(name)
                    info.size = len(data)
                    dst.addfile(info, io.BytesIO(data))
        os.remove(src_tar)
        docker("load", "-i", dst_tar)

    after = inspect(args.dst)
    checks = {
        "layers": before["RootFS"]["Layers"] == after["RootFS"]["Layers"],
        "cmd": before["Config"].get("Cmd") == after["Config"].get("Cmd"),
        "entrypoint": before["Config"].get("Entrypoint") == after["Config"].get("Entrypoint"),
        "workdir": before["Config"].get("WorkingDir") == after["Config"].get("WorkingDir"),
        "healthcheck": before["Config"].get("Healthcheck") == after["Config"].get("Healthcheck"),
        "ports": before["Config"].get("ExposedPorts") == after["Config"].get("ExposedPorts"),
        "labels": before["Config"].get("Labels") == after["Config"].get("Labels"),
        "user": before["Config"].get("User") == after["Config"].get("User"),
    }
    names_after = sorted(e.split("=", 1)[0] for e in after["Config"].get("Env") or [])
    print(f"{args.src} -> {args.dst}: env {len(before['Config'].get('Env') or [])} -> {len(names_after)}; "
          f"dropped {len(dropped)}; kept {', '.join(names_after)}")
    failed = [k for k, ok in checks.items() if not ok]
    if failed or not set(names_after) <= keep:
        print(f"ПРОВАЛ сверки: {failed or 'лишние имена'}", file=sys.stderr)
        return 1
    print("сверка: слои, CMD, ENTRYPOINT, WORKDIR, HEALTHCHECK, EXPOSE, LABEL, USER совпадают")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
