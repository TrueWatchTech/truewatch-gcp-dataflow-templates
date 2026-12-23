import types

import pytest

from truewatch_pubsub import config
from truewatch_pubsub.config import ConfigError

TOKEN = "abcdefghijklmnop0123"


def test_site_url():
    assert config.resolve_base_url(site="id1") == "https://id1-openway.truewatch.com"


@pytest.mark.parametrize("url,expected", [
    ("https://dw.example.com", "https://dw.example.com"),
    ("https://dw.example.com/", "https://dw.example.com"),
    ("https://dw.example.com:8443/v1/write/logging", "https://dw.example.com:8443"),
])
def test_url_ok(url, expected):
    assert config.resolve_base_url(url=url) == expected


@pytest.mark.parametrize("kw", [
    {}, {"site": "id1", "url": "https://x.example.com"}, {"site": "ID1"}, {"site": "id1.evil"},
    {"url": "http://dw.example.com"}, {"url": "https://dw.example.com?token=x"},
    {"url": "https://u:p@dw.example.com"}, {"url": "https://dw.example.com/other"},
    {"url": "https://10.0.0.1"}, {"url": "https://dw.example.com /"},
])
def test_url_rejected(kw):
    with pytest.raises(ConfigError):
        config.resolve_base_url(**kw)


def test_source():
    assert config.validate_source("gcp_lb") == "gcp_lb"
    for bad in ("", "1abc", "a b", "a,b"):
        with pytest.raises(ConfigError):
            config.validate_source(bad)


def test_secret_id_normalised():
    assert config.normalise_secret_id("projects/p/secrets/tw-token") == \
        "projects/p/secrets/tw-token/versions/latest"
    assert config.normalise_secret_id("projects/p/secrets/tw-token/versions/3") == \
        "projects/p/secrets/tw-token/versions/3"
    with pytest.raises(ConfigError):
        config.normalise_secret_id("tw-token")


def test_token_validation():
    assert config.validate_token(" %s\n" % TOKEN) == TOKEN
    with pytest.raises(ConfigError):
        config.validate_token("tkn_" + "a" * 32)     # workspace token refused
    with pytest.raises(ConfigError):
        config.validate_token("short")


def test_load_token_from_secret_manager_fake():
    seen = {}

    class Client:
        def access_secret_version(self, name):
            seen["name"] = name
            return types.SimpleNamespace(payload=types.SimpleNamespace(data=TOKEN.encode()))

    assert config.load_token("projects/p/secrets/s", secret_client_factory=Client) == TOKEN
    assert seen["name"] == "projects/p/secrets/s/versions/latest"


def test_load_token_local_env():
    assert config.load_token(None, environ={config.LOCAL_TOKEN_ENV: TOKEN}) == TOKEN
    with pytest.raises(ConfigError):
        config.load_token(None, environ={})
