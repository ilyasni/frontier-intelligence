import importlib.util
from pathlib import Path


def _load():
    path = Path(__file__).resolve().parents[1] / "scripts" / "check_image_env.py"
    spec = importlib.util.spec_from_file_location("check_image_env", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


PY_SLIM = ["PATH", "LANG", "GPG_KEY", "PYTHON_VERSION", "PYTHON_SHA256"]


def test_clean_python_image_with_project_env_passes():
    assert _load().classify(PY_SLIM + ["PYTHONPATH", "PLAYWRIGHT_BROWSERS_PATH"]) == []


def test_baked_secret_is_flagged_by_name_only():
    problems = _load().classify(PY_SLIM + ["GIGACHAT_CREDENTIALS", "DATABASE_URL"])
    assert problems and "GIGACHAT_CREDENTIALS" in problems[0] and "DATABASE_URL" in problems[0]


def test_many_non_secret_vars_look_like_baked_env():
    names = PY_SLIM + [f"TREND_ALERT_SETTING_{i}" for i in range(20)]
    assert any("похоже на запечённый" in p for p in _load().classify(names))


def test_known_false_positives_are_not_secrets():
    assert _load().classify(PY_SLIM + ["ADMIN_OPENROUTER_KEY_REFRESH_CRON"]) == []
