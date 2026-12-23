"""Template parameter validation and the DataWay token lookup. No Beam import."""
import os
import re
import urllib.parse

from .convert import MEASUREMENT_RE
from .sender import WRITE_PATH

SITE_RE = re.compile(r"^[a-z]{2,4}[0-9]{1,2}$")                 # id1, ap1, us1, eu1, ...
HOSTNAME_RE = re.compile(r"^(?=.{1,253}$)([a-z0-9]([a-z0-9\-]{0,61}[a-z0-9])?\.)+[a-z]{2,63}$")
SECRET_RE = re.compile(r"^projects/[^/\s]+/secrets/[A-Za-z0-9_\-]{1,255}(/versions/(latest|[0-9]+))?$")
CLIENT_TOKEN_RE = re.compile(r"^[A-Za-z0-9_\-]{16,128}$")
LOCAL_TOKEN_ENV = "TRUEWATCH_CLIENT_TOKEN"


class ConfigError(ValueError):
    pass


def resolve_base_url(site=None, url=None):
    """Exactly one of site ("id1") or url ("https://host[:port]") -> https base URL."""
    if bool(site) == bool(url):
        raise ConfigError("set exactly one of site or url")
    if site:
        if not SITE_RE.match(site):
            raise ConfigError("site must look like id1, ap1 or us1")
        return "https://%s-openway.truewatch.com" % site
    if any(c.isspace() for c in url):
        raise ConfigError("url contains whitespace")
    try:
        u = urllib.parse.urlsplit(url)
        port = u.port
    except ValueError:
        raise ConfigError("url is not a URL")
    if u.scheme != "https":
        raise ConfigError("url must be https://")
    if u.username is not None or u.password is not None or "@" in u.netloc:
        raise ConfigError("url must not contain credentials")
    if u.query or u.fragment or "?" in url or "#" in url:
        raise ConfigError("url must not contain a query string; the token comes from Secret Manager")
    if u.path not in ("", "/", WRITE_PATH):
        raise ConfigError("url path must be empty or " + WRITE_PATH)
    host = (u.hostname or "").lower()
    if not HOSTNAME_RE.match(host):
        raise ConfigError("url host must be a DNS name")
    return "https://%s%s" % (host, ":%d" % port if port else "")


def validate_source(source):
    if not MEASUREMENT_RE.match(source or ""):
        raise ConfigError("source must match [A-Za-z][A-Za-z0-9_]{0,63}")
    return source


def normalise_secret_id(secret_id):
    if not SECRET_RE.match(secret_id or ""):
        raise ConfigError("tokenSecretId must be projects/<p>/secrets/<name>[/versions/<v>]")
    return secret_id if "/versions/" in secret_id else secret_id + "/versions/latest"


def validate_token(token):
    token = (token or "").strip()
    if not CLIENT_TOKEN_RE.match(token):
        raise ConfigError("DataWay token has an unexpected shape (expected a Client Token)")
    if token.startswith("tkn_"):
        raise ConfigError("a workspace tkn_ token is refused; use a write-only Client Token")
    return token


def load_token(secret_id=None, environ=None, secret_client_factory=None):
    """Token from Secret Manager; without a secret id, from TRUEWATCH_CLIENT_TOKEN (local runs)."""
    if secret_id:
        name = normalise_secret_id(secret_id)
        if secret_client_factory is None:
            from google.cloud import secretmanager      # only on workers / launcher
            secret_client_factory = secretmanager.SecretManagerServiceClient
        response = secret_client_factory().access_secret_version(name=name)
        return validate_token(response.payload.data.decode("utf-8"))
    environ = os.environ if environ is None else environ
    if environ.get(LOCAL_TOKEN_ENV):
        return validate_token(environ[LOCAL_TOKEN_ENV])
    raise ConfigError("set tokenSecretId (or %s for a local run)" % LOCAL_TOKEN_ENV)
