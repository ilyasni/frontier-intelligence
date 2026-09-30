import importlib.util
import os
from pathlib import Path
from types import SimpleNamespace


def _load_run_proxy_module(monkeypatch):
    run_proxy_path = (
        Path(__file__).resolve().parents[1] / "gpt2giga-proxy" / "run_proxy.py"
    )
    spec = importlib.util.spec_from_file_location("gpt2giga_run_proxy", run_proxy_path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_run_proxy_uses_dotted_cli_flags(monkeypatch) -> None:
    module = _load_run_proxy_module(monkeypatch)
    captured: dict = {}

    def _fake_run(args, env=None):
        captured["args"] = args
        captured["env"] = env
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(module.subprocess, "run", _fake_run)
    monkeypatch.setenv("GPT2GIGA_HOST", "0.0.0.0")
    monkeypatch.setenv("GPT2GIGA_PROXY_PORT", "8090")
    monkeypatch.setenv("GPT2GIGA_LOG_LEVEL", "INFO")
    monkeypatch.setenv("GPT2GIGA_TIMEOUT", "600")
    monkeypatch.setenv("GPT2GIGA_EMBEDDINGS", "EmbeddingsGigaR")
    monkeypatch.setenv("GPT2GIGA_PASS_MODEL", "True")
    monkeypatch.setenv("GPT2GIGA_ENABLE_IMAGES", "True")
    monkeypatch.setenv("GIGACHAT_BASE_URL", "https://gigachat.devices.sberbank.ru/api/v1")
    monkeypatch.setenv("GIGACHAT_VERIFY_SSL_CERTS", "False")
    monkeypatch.setenv("GIGACHAT_MODEL", "GigaChat-Max")
    monkeypatch.setenv("GIGACHAT_MAX_RETRIES", "3")
    monkeypatch.setenv("GIGACHAT_RETRY_BACKOFF_FACTOR", "0.5")
    monkeypatch.setenv("GIGACHAT_CREDENTIALS", "secret")
    monkeypatch.setenv("GIGACHAT_SCOPE", "GIGACHAT_API_PERS")

    rc = module.main()

    assert rc == 0
    args = captured["args"]
    assert "--proxy.host" in args
    assert "--proxy.port" in args
    assert "--proxy.pass-model" in args
    assert "--proxy.enable-images" in args
    assert "--proxy.embeddings" in args
    assert "--gigachat.timeout" in args
    assert "--gigachat.base-url" in args
    assert "--gigachat.verify-ssl-certs" in args
    assert "--gigachat.max-retries" in args
    assert "--gigachat.retry-backoff-factor" in args
    assert "--gigachat.model" in args
    assert "--gigachat.credentials" not in args, "ключ в argv виден через ps на хосте"
    assert "secret" not in args
    assert captured["env"]["GIGACHAT_CREDENTIALS"] == "secret"
    assert "--gigachat.scope" in args
    assert "--proxy-pass-model" not in args
    assert "--proxy-host" not in args
    assert "--gigachat-base-url" not in args


def _capture(monkeypatch, module) -> dict:
    captured: dict = {}

    def _fake_run(args, env=None):
        captured["args"] = args
        captured["env"] = env
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(module.subprocess, "run", _fake_run)
    return captured


def test_tls_verified_by_default_with_ca_bundle(monkeypatch) -> None:
    module = _load_run_proxy_module(monkeypatch)
    captured = _capture(monkeypatch, module)
    insecure = ("PYTHONHTTPSVERIFY", "CURL_CA_BUNDLE", "REQUESTS_CA_BUNDLE", "SSL_CERT_FILE")
    for name in ("GIGACHAT_VERIFY_SSL_CERTS", *insecure):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("GIGACHAT_CA_BUNDLE_FILE", "/etc/gigachat/russian_trusted_root_ca.crt")

    assert module.main() == 0
    args = captured["args"]
    assert args[args.index("--gigachat.verify-ssl-certs") + 1] == "True"
    assert args[args.index("--gigachat.ca-bundle-file") + 1] == "/etc/gigachat/russian_trusted_root_ca.crt"
    for name in insecure:
        assert name not in captured["env"], f"run_proxy не должен подставлять {name}"


def test_explicit_opt_out_does_not_pass_ca_bundle(monkeypatch) -> None:
    module = _load_run_proxy_module(monkeypatch)
    captured = _capture(monkeypatch, module)
    monkeypatch.setenv("GIGACHAT_VERIFY_SSL_CERTS", "False")
    monkeypatch.setenv("GIGACHAT_CA_BUNDLE_FILE", "/etc/gigachat/russian_trusted_root_ca.crt")

    assert module.main() == 0
    args = captured["args"]
    assert args[args.index("--gigachat.verify-ssl-certs") + 1] == "False"
    assert "--gigachat.ca-bundle-file" not in args
    # SDK gigachat: ca_bundle_file из окружения перекрыл бы verify_ssl_certs=False.
    assert "GIGACHAT_CA_BUNDLE_FILE" not in captured["env"]


def test_settings_tls_verify_prefers_ca_bundle() -> None:
    from shared.config import Settings

    # conftest подменяет pydantic_settings заглушкой — проверяем само свойство.
    def verify(flag: bool, bundle: str):
        return Settings.gigachat_tls_verify.fget(
            SimpleNamespace(gigachat_verify_ssl_certs=flag, gigachat_ca_bundle_file=bundle)
        )

    assert verify(True, "/ca.crt") == "/ca.crt"
    assert verify(True, "") is True
    assert verify(False, "/ca.crt") is False
