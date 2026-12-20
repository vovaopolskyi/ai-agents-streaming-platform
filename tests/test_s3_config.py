import pytest

from streaming_platform.storage.config import (
    DEFAULT_S3_BUCKET,
    DEFAULT_S3_ENDPOINT_URL,
    TEST_ONLY_S3_ACCESS_KEY,
    TEST_ONLY_S3_SECRET_KEY,
    S3Config,
)


def test_s3_config_defaults_to_local_test_minio_settings():
    cfg = S3Config.from_env({})

    assert cfg.endpoint_url == DEFAULT_S3_ENDPOINT_URL
    assert cfg.bucket == DEFAULT_S3_BUCKET
    assert cfg.access_key == TEST_ONLY_S3_ACCESS_KEY
    assert cfg.secret_key == TEST_ONLY_S3_SECRET_KEY
    assert cfg.path_style is True


def test_s3_config_from_env_requires_explicit_credentials_when_test_defaults_disabled():
    with pytest.raises(ValueError, match="Missing S3 credentials"):
        S3Config.from_env({}, allow_test_defaults=False)

    cfg = S3Config.from_env(
        {
            "S3_ENDPOINT_URL": "http://127.0.0.1:9900/",
            "S3_BUCKET": "custom-lake",
            "S3_ACCESS_KEY": "test-user",
            "S3_SECRET_KEY": "test-secret",
            "S3_REGION": "eu-central-1",
            "S3_PATH_STYLE": "false",
        },
        allow_test_defaults=False,
    )
    assert cfg.endpoint_url == "http://127.0.0.1:9900"
    assert cfg.bucket == "custom-lake"
    assert cfg.region == "eu-central-1"
    assert cfg.path_style is False


def test_s3_config_redacts_secrets_in_repr_and_safe_dict():
    cfg = S3Config(access_key="my-access-key", secret_key="super-secret-value")

    assert "super-secret-value" not in repr(cfg)
    assert "my-access-key" not in repr(cfg)
    safe = cfg.to_safe_dict()
    assert safe["access_key"] == "***"
    assert safe["secret_key"] == "***"
    assert safe["bucket"] == DEFAULT_S3_BUCKET


def test_s3_config_rejects_invalid_inputs():
    with pytest.raises(ValueError, match="endpoint_url"):
        S3Config(endpoint_url="ftp://localhost:9000")
    with pytest.raises(ValueError, match="bucket"):
        S3Config(bucket="Invalid_Bucket!")
    with pytest.raises(ValueError, match="access_key"):
        S3Config(access_key="  ")
    with pytest.raises(ValueError, match="secret_key"):
        S3Config(secret_key="")
    with pytest.raises(ValueError, match="Invalid S3 region"):
        S3Config(region="us-east-1<bad>")
