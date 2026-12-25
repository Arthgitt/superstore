import pytest

from superstore import config


@pytest.fixture(autouse=True)
def clean(monkeypatch, tmp_path):
    for k in ("SUPERSTORE_ADMIN_KEY", "SUPERSTORE_DB_PASSWORD", "SUPERSTORE_META_DSN", "SUPERSTORE_S3_ENDPOINT",
              "SUPERSTORE_S3_SECRET_KEY", "SUPERSTORE_CA", "PGPASSWORD"):
        monkeypatch.setenv(k, "")  # so that it is restored after the test
        monkeypatch.delenv(k)
    monkeypatch.chdir(tmp_path)


def test_env_file_fills_gaps_only(monkeypatch, tmp_path):
    (tmp_path / ".env").write_text("# note\nSUPERSTORE_ADMIN_KEY=from-the-file-123\nSUPERSTORE_DB_PASSWORD=file\n"
                                   "COCKROACH_LICENSE=secret\n")
    monkeypatch.setenv("SUPERSTORE_DB_PASSWORD", "environment")
    config.load_env_file()
    assert config.admin_key() == "from-the-file-123"
    assert config.required("SUPERSTORE_DB_PASSWORD") == "environment"
    assert config.env("COCKROACH_LICENSE", "not loaded") == "not loaded"


@pytest.mark.parametrize("key", [None, "short", "dev-admin-key"])
def test_no_or_known_admin_keys_are_refused(monkeypatch, key):
    if key:
        monkeypatch.setenv("SUPERSTORE_ADMIN_KEY", key)
    with pytest.raises(config.ConfigError):
        config.admin_key()


def test_the_password_is_not_in_the_dsn(monkeypatch):
    monkeypatch.setenv("SUPERSTORE_DB_PASSWORD", "hunter2hunter2")
    assert "hunter2" not in config.meta_dsn() and "sslmode=verify-full" in config.meta_dsn()


def test_own_ca_is_only_for_the_local_store(monkeypatch, tmp_path):
    (tmp_path / "ca.crt").write_text("x")
    monkeypatch.setenv("SUPERSTORE_CA", "ca.crt")
    monkeypatch.setenv("SUPERSTORE_S3_SECRET_KEY", "x")
    assert config.s3_config().ca == "ca.crt"
    monkeypatch.setenv("SUPERSTORE_S3_ENDPOINT", "https://s3.us-east-1.amazonaws.com")
    assert config.s3_config().ca is None
