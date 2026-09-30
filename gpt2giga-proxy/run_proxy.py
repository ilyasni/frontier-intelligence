"""
Запуск gpt2giga с флагами CLI из переменных окружения.

TLS к GigaChat проверяется всегда, когда не выключен явно: хосты Сбера подписаны Russian Trusted
Root CA, его путь приходит в GIGACHAT_CA_BUNDLE_FILE (compose монтирует config/certs). Прежний
обходной патч disable_ssl.py убран: без проверки ключ авторизации уходил в OAuth кому угодно на пути.
"""
import os
import subprocess


def _env_bool(name: str, default: str) -> bool:
    return os.getenv(name, default).strip().lower() in ("1", "true", "yes")


def main() -> int:
    host = os.getenv("GPT2GIGA_HOST", "0.0.0.0")
    port = os.getenv("GPT2GIGA_PROXY_PORT", "8090")
    log_level = os.getenv("GPT2GIGA_LOG_LEVEL", "INFO")
    timeout = os.getenv("GPT2GIGA_TIMEOUT", "600")
    embeddings = os.getenv("GPT2GIGA_EMBEDDINGS", "EmbeddingsGigaR")
    pass_model = _env_bool("GPT2GIGA_PASS_MODEL", "True")
    enable_images = _env_bool("GPT2GIGA_ENABLE_IMAGES", "True")
    gigachat_model = os.getenv("GIGACHAT_MODEL", "").strip()
    max_retries = os.getenv("GIGACHAT_MAX_RETRIES", "3").strip()
    retry_backoff = os.getenv("GIGACHAT_RETRY_BACKOFF_FACTOR", "0.5").strip()
    base_url = os.getenv(
        "GIGACHAT_BASE_URL",
        "https://gigachat.devices.sberbank.ru/api/v1",
    )
    verify_ssl = _env_bool("GIGACHAT_VERIFY_SSL_CERTS", "True")
    ca_bundle = os.getenv("GIGACHAT_CA_BUNDLE_FILE", "").strip()

    args: list[str] = [
        "gpt2giga",
        "--proxy.host",
        host,
        "--proxy.port",
        port,
        "--proxy.log-level",
        log_level,
        "--proxy.pass-model",
        "True" if pass_model else "False",
        "--proxy.enable-images",
        "True" if enable_images else "False",
        "--gigachat.timeout",
        timeout,
        "--proxy.embeddings",
        embeddings,
        "--gigachat.base-url",
        base_url,
        "--gigachat.verify-ssl-certs",
        "True" if verify_ssl else "False",
        "--gigachat.max-retries",
        max_retries,
        "--gigachat.retry-backoff-factor",
        retry_backoff,
    ]

    if _env_bool("GPT2GIGA_VERBOSE", "False"):
        args.extend(["--proxy.log-level", "DEBUG"])

    # Ключ не передаём аргументом: argv виден в /proc и `ps` на хосте. gpt2giga читает
    # GIGACHAT_CREDENTIALS из окружения сам (pydantic-settings, env_prefix gigachat_).

    scope = os.getenv("GIGACHAT_SCOPE")
    if scope:
        args.extend(["--gigachat.scope", scope])

    if gigachat_model:
        args.extend(["--gigachat.model", gigachat_model])

    env = os.environ.copy()
    if verify_ssl and ca_bundle:
        args.extend(["--gigachat.ca-bundle-file", ca_bundle])
    else:
        # SDK gigachat: заданный ca_bundle_file перекрывает verify_ssl_certs=False — явный
        # откат проверки иначе не сработал бы.
        env.pop("GIGACHAT_CA_BUNDLE_FILE", None)

    proc = subprocess.run(args, env=env)
    return int(proc.returncode)


if __name__ == "__main__":
    raise SystemExit(main())
