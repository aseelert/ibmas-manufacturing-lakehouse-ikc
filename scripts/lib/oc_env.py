"""`oc` with the credentials from .env — never the ambient oc context.

The machine's current `oc` context is arbitrary (an OrbStack cluster, an expired login, another
site's cluster). Everything in this repo that shells out to `oc` therefore runs against a
PRIVATE kubeconfig (.state/kubeconfig, mode 0600) that is logged in with exactly what .env says:

    WXD_OPENSHIFT_API   the API server        WXD_OC_USER / WXD_OC_PASSWORD   the login
    WXD_OC_TOKEN        optional: an existing OpenShift token instead of user/password
    WXD_OPENSHIFT_CA    optional: CA bundle for the API server and the OAuth route

`use()` sets KUBECONFIG for this process (children inherit it). When .env has no usable
credentials (missing, or the placeholder password) KUBECONFIG is pointed at a file that does not
exist, so `oc` fails with "not logged in" instead of silently talking to a wrong cluster.
~/.kube/config is never read or written.

The login does not run `oc login`: the password would sit in argv (visible in `ps`) and the old
`--insecure-skip-tls-verify` was saved into the kubeconfig. Instead the token comes from the
OpenShift OAuth server's challenge flow (GET <oauth>/oauth/authorize?client_id=
openshift-challenging-client&response_type=token, Basic auth, token in the Location fragment) over
verified TLS, and the kubeconfig is written here, with `certificate-authority` set.

TLS trust, in order: WXD_OPENSHIFT_CA from .env, else the CA pinned on first contact in
.state/ocp-ca.<api-host>.pem (the self-signed roots the API server and the OAuth route present;
the SHA-256 fingerprints are printed once - compare them with `oc get cm -n openshift-config-managed
kube-apiserver-server-ca` or the cluster console). A changed certificate is then refused, never
re-trusted silently: delete that file (or set WXD_OPENSHIFT_CA) to accept it. When no
certificate can be read at all (openssl missing, handshake refused) the login verifies against
the system trust store instead, with a warning - it is never made with verification off, since
the password travels in that request.

    from lib import oc_env
    oc_env.use()                      # then subprocess.run(["oc", ...]) as usual

Shell: `bin/demo` calls `python scripts/lib/oc_env.py --kubeconfig` from `_load_env`.
`--kubeconfig` prints the path (exit 0) or the reason on stderr (exit 1).
"""
from __future__ import annotations

import base64
import hashlib
import http.client
import json
import os
import shutil
import socket
import ssl
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlparse

ROOT = Path(__file__).resolve().parents[2]
KUBECONFIG = ROOT / ".state" / "kubeconfig"
UNUSABLE = ROOT / ".state" / "kubeconfig.unusable"
CLUSTER_CA = ROOT / "certs" / "watsonxdata-ca.pem"     # ingress CA bundle written by setup (may not exist yet)
CONTEXT = "admin"                                      # the one context in the private kubeconfig
_PLACEHOLDERS = ("", "replace-with-kubeadmin-password", "changeme")


def _stdlib_ssl_context() -> type:
    """The pristine stdlib ssl.SSLContext, even after tls.init() replaced ssl.SSLContext by
    truststore's subclass (which would mix the OS store into what must be a pinned-only trust
    decision). Looked up lazily from the MRO, so import order does not matter."""
    for cls in ssl.SSLContext.__mro__:
        if cls.__module__ == "ssl" and cls.__name__ == "SSLContext":
            return cls
    return ssl.SSLContext


def _env(key: str) -> str:
    v = os.getenv(key, "").strip()
    if v:
        return v
    try:
        from dotenv import dotenv_values
        return (dotenv_values(ROOT / ".env").get(key) or "").strip()
    except ImportError:
        return ""


def _warn(msg: str) -> None:
    print(f"  [oc] WARN {msg}", file=sys.stderr)


#: Every `oc` call here asks the API server for an answer within this much time
#: (`--request-timeout`), and the process itself is killed a little later — an
#: unreachable or wedged API used to block the caller for minutes, silently.
OC_REQUEST_TIMEOUT = 10
#: HTTPS calls (OAuth discovery, the token request) give up after this many seconds.
HTTP_TIMEOUT = 20
#: Reading a served certificate chain with `openssl s_client`.
CERT_TIMEOUT = 15


class OcTimeout(RuntimeError):
    """An `oc` call did not answer in time; the message is the user-facing reason."""


def _run(args: list[str], timeout: int = OC_REQUEST_TIMEOUT + 5) -> subprocess.CompletedProcess:
    """`oc …` on the private kubeconfig, bounded twice: --request-timeout for the API
    round trip, and a process timeout a few seconds above it. A timeout raises OcTimeout
    with a reason that names the API and what to check — never a bare TimeoutExpired."""
    if args and args[0] == "oc" and not any(a.startswith("--request-timeout") for a in args):
        args = [args[0], f"--request-timeout={OC_REQUEST_TIMEOUT}s", *args[1:]]
    try:
        return subprocess.run(args, capture_output=True, text=True, timeout=timeout,
                              env={**os.environ, "KUBECONFIG": str(KUBECONFIG)})
    except subprocess.TimeoutExpired:
        api = _env("WXD_OPENSHIFT_API") or "the OpenShift API"
        raise OcTimeout(f"`{' '.join(a for a in args[:3] if not a.startswith('--request'))}` "
                        f"against {api} timed out after {timeout}s - check VPN / network "
                        f"and WXD_OPENSHIFT_API in .env") from None


# ── TLS: certificates a host serves, and the pinned CA ──────────────────────────────────────────

def served_certs(host: str, port: int = 443, timeout: int = CERT_TIMEOUT) -> list[dict]:
    """The certificates a TLS endpoint presents, in order: [{pem, subject, issuer}].
    Unverified on purpose (this is how a first contact learns what to pin). [] on any failure."""
    if not host or not shutil.which("openssl"):
        return []
    try:
        p = subprocess.run(["openssl", "s_client", "-showcerts", "-servername", host,
                            "-connect", f"{host}:{port}"],
                           input="", capture_output=True, text=True, timeout=timeout)
    except (subprocess.TimeoutExpired, OSError):
        return []
    out, subject, issuer, pem = [], "", "", None
    for line in p.stdout.splitlines():
        s = line.strip()
        if pem is not None:
            pem.append(line)
            if s == "-----END CERTIFICATE-----":
                out.append({"pem": "\n".join(pem), "subject": subject, "issuer": issuer})
                pem, subject, issuer = None, "", ""
        elif s == "-----BEGIN CERTIFICATE-----":
            pem = [line]
        elif " s:" in f" {s}" and s.split(" ", 1)[0].isdigit():
            subject = s.split("s:", 1)[1].strip()
        elif s.startswith("i:"):
            issuer = s[2:].strip()
    return out


def served_chain(host: str, port: int = 443, timeout: int = CERT_TIMEOUT) -> list[str]:
    """The PEM certificates a TLS endpoint presents, in order ([] when none could be read)."""
    return [c["pem"] for c in served_certs(host, port, timeout)]


def fingerprint(pem: str) -> str:
    """SHA-256 fingerprint of a PEM certificate, colon-separated like `openssl x509 -fingerprint`."""
    digest = hashlib.sha256(ssl.PEM_cert_to_DER_cert(pem)).hexdigest().upper()
    return ":".join(digest[i:i + 2] for i in range(0, len(digest), 2))


def _host_port(url: str, default: int = 443) -> tuple[str, int]:
    u = urlparse(url if "//" in url else f"https://{url}")
    return u.hostname or "", u.port or default


def ca_path(api: str) -> Path:
    """Where the CA pinned for this API server lives (one file per cluster)."""
    return ROOT / ".state" / f"ocp-ca.{_host_port(api)[0] or 'unknown'}.pem"


def _ssl_context(ca: str | None) -> ssl.SSLContext:
    """Verifying context trusting ONLY `ca` (+ the cluster CA bundle). With ca None (no certificate
    could be read to pin) it verifies against the system trust store - never unverified: the
    password goes into this connection's Authorization header."""
    base = _stdlib_ssl_context()
    ctx = base(ssl.PROTOCOL_TLS_CLIENT)             # CERT_REQUIRED + hostname check
    if ca is None:
        ctx.load_default_certs()
        return ctx
    ctx.load_verify_locations(cafile=ca)
    if CLUSTER_CA.is_file() and str(CLUSTER_CA) != ca:
        ctx.load_verify_locations(cafile=str(CLUSTER_CA))
    # The stdlib setter resolves the module global `ssl.SSLContext`; once tls.init() swapped in
    # truststore's subclass that recurses forever (Python 3.14), so restore it for the assignment.
    patched = ssl.SSLContext
    ssl.SSLContext = base
    try:
        ctx.verify_flags |= getattr(ssl, "VERIFY_X509_PARTIAL_CHAIN", 0)   # a pinned non-root still anchors
    finally:
        ssl.SSLContext = patched
    return ctx


def _oauth_issuer(api: str, ctx: ssl.SSLContext) -> str:
    """The OAuth server of this cluster, from the API's well-known document (guess when the API
    does not answer). A TLS verification failure is raised, never papered over with the guess."""
    try:
        with urllib.request.urlopen(f"{api}/.well-known/oauth-authorization-server",
                                    context=ctx, timeout=HTTP_TIMEOUT) as r:
            ep = json.loads(r.read().decode()).get("authorization_endpoint") or ""
            if ep:
                return ep
    except urllib.error.URLError as exc:
        if isinstance(exc.reason, ssl.SSLError):
            raise exc.reason
    except ssl.SSLError:
        raise
    except (OSError, ValueError):
        pass
    host = _host_port(api)[0]
    return f"https://oauth-openshift.apps.{host[4:] if host.startswith('api.') else host}/oauth/authorize"


def _roots(certs: list[dict]) -> list[str]:
    """What to pin from a served chain: its self-signed roots (stable for years), else all of it."""
    roots = [c["pem"] for c in certs if c["subject"] and c["subject"] == c["issuer"]]
    return roots or [c["pem"] for c in certs]


def api_ca(api: str) -> str | None:
    """CA bundle that verifies the API server and the OAuth route, or None (verification off)."""
    explicit = _env("WXD_OPENSHIFT_CA")
    if explicit:
        p = Path(explicit).expanduser()
        p = p if p.is_absolute() else ROOT / p
        if p.is_file():
            return str(p)
        _warn(f"WXD_OPENSHIFT_CA={explicit} is not a file - ignored")
    pinned = ca_path(api)
    if pinned.is_file():
        return str(pinned)
    # First contact: trust on first use, loudly. The OAuth host comes from the API's own
    # well-known document, read over TLS that is already verified against the API's root.
    host, port = _host_port(api, 6443)
    api_certs = served_certs(host, port)
    if not api_certs:
        return None
    pems = _roots(api_certs)
    tmp = pinned.with_name(pinned.name + f".tmp.{os.getpid()}")
    pinned.parent.mkdir(parents=True, exist_ok=True)
    tmp.write_text("\n".join(p.strip() for p in pems) + "\n")
    try:
        oauth_host = _host_port(_oauth_issuer(api, _ssl_context(str(tmp))))[0]
    finally:
        tmp.unlink()
    for pem in _roots(served_certs(oauth_host)):
        if pem not in pems:
            pems.append(pem)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write("\n".join(p.strip() for p in pems) + "\n")
    os.replace(tmp, pinned)
    seen = host if oauth_host in ("", host) else f"{host} and {oauth_host}"
    _warn(f"first contact: trusting the CA certificates presented by {seen} "
          f"(pinned in {pinned.relative_to(ROOT)}):")
    for pem in pems:
        print(f"         SHA-256 {fingerprint(pem)}", file=sys.stderr)
    print("         compare with the cluster's CA, or set WXD_OPENSHIFT_CA in .env to pin it yourself",
          file=sys.stderr)
    return str(pinned)


# ── login ───────────────────────────────────────────────────────────────────────────────────────

def _oauth_token(api: str, user: str, pw: str, ca: str | None) -> tuple[str | None, str]:
    """(token, '') from the OAuth challenge flow, or (None, reason). The password goes only into
    an Authorization header over (verified) TLS - never into argv, a file or a log."""
    ctx = _ssl_context(ca)
    # no CA = nothing could be pinned and the system trust store was used
    hint = (f"if the cluster certificate really changed, delete {ca} (or set WXD_OPENSHIFT_CA) and re-run"
            if ca else "no certificate could be read to pin and the system trust store does not "
                       "verify it - check that WXD_OPENSHIFT_API is the cluster's HTTPS API URL "
                       "(usually :6443), or set WXD_OPENSHIFT_CA in .env to the cluster's CA bundle")
    try:
        endpoint = urlparse(_oauth_issuer(api, ctx))
    except ssl.SSLError as exc:
        return None, f"TLS verification of {api} failed ({exc.reason or exc}) - {hint}"
    query = urlencode({"client_id": "openshift-challenging-client", "response_type": "token"})
    basic = base64.b64encode(f"{user}:{pw}".encode()).decode()
    conn = http.client.HTTPSConnection(endpoint.hostname, endpoint.port or 443, context=ctx,
                                       timeout=HTTP_TIMEOUT)
    try:
        conn.request("GET", f"{endpoint.path or '/oauth/authorize'}?{query}",
                     headers={"Authorization": f"Basic {basic}", "X-CSRF-Token": "1"})
        resp = conn.getresponse()
        status, location = resp.status, resp.getheader("Location") or ""
        resp.read()
    except ssl.SSLError as exc:
        return None, f"TLS verification of {endpoint.hostname} failed ({exc.reason or exc}) - {hint}"
    except (socket.timeout, TimeoutError):
        return None, (f"OAuth server {endpoint.hostname} did not answer within {HTTP_TIMEOUT}s - "
                      "check VPN / network")
    except OSError as exc:
        return None, f"OAuth server {endpoint.hostname} not reachable: {exc}"
    finally:
        conn.close()
    loc = urlparse(location)
    params = {**parse_qs(loc.query), **parse_qs(loc.fragment)}
    if status in (302, 303) and params.get("access_token"):
        return params["access_token"][0], ""
    if status == 401:
        return None, f"the OpenShift OAuth server rejected the .env login for '{user}' (401) - check WXD_OC_USER / WXD_OC_PASSWORD"
    err = (params.get("error_description") or params.get("error") or [""])[0]
    return None, f"OAuth authorize answered HTTP {status}{': ' + err if err else ''}"


def _write_kubeconfig(api: str, token: str, ca: str | None) -> None:
    """The private kubeconfig, written directly (mode 0600 from the first byte) - the token never
    passes through argv. JSON is valid kubeconfig."""
    cluster: dict = {"server": api}
    if ca:
        cluster["certificate-authority"] = ca
    # no ca: oc verifies against the system trust store (the login above already did)
    cfg = {"apiVersion": "v1", "kind": "Config", "preferences": {},
           "clusters": [{"name": "wxd-ocp", "cluster": cluster}],
           "users": [{"name": "wxd-ocp-user", "user": {"token": token}}],
           "contexts": [{"name": CONTEXT, "context": {"cluster": "wxd-ocp", "user": "wxd-ocp-user"}}],
           "current-context": CONTEXT}
    KUBECONFIG.parent.mkdir(parents=True, exist_ok=True)
    tmp = KUBECONFIG.with_name(KUBECONFIG.name + f".tmp.{os.getpid()}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        json.dump(cfg, fh, indent=2)
    os.replace(tmp, KUBECONFIG)
    os.chmod(KUBECONFIG, 0o600)


def login(api: str, user: str, pw: str, token: str = "") -> tuple[str | None, str]:
    """Log in to `api` into the private kubeconfig only. (path, '') or (None, reason)."""
    api = api.rstrip("/")
    ca = api_ca(api)
    if ca is None:
        _warn(f"no certificate could be read from {api} to pin - verifying it against the "
              f"system trust store (set WXD_OPENSHIFT_CA in .env for a self-signed cluster CA)")
    if not token:
        token, why = _oauth_token(api, user, pw, ca)
        if not token:
            return None, why
    _write_kubeconfig(api, token, ca)
    who = _run(["oc", "whoami"])
    if who.returncode != 0:
        msg = ((who.stderr or who.stdout).strip().splitlines() or ["oc whoami failed"])[-1][:200]
        if "x509" in msg or "certificate" in msg:
            msg += f" - the API certificate does not match {ca}; delete it (or set WXD_OPENSHIFT_CA) if that is expected"
        return None, "login with the .env credentials failed: " + msg
    return str(KUBECONFIG), ""


def _insecure_kubeconfig() -> bool:
    try:
        text = KUBECONFIG.read_text()
    except OSError:
        return False
    return "insecure-skip-tls-verify" in text and "certificate-authority" not in text


def ensure() -> tuple[str | None, str]:
    """(kubeconfig path, '') when logged in with the .env credentials, else (None, reason)."""
    if not shutil.which("oc"):
        return None, "oc is not installed"
    api = _env("WXD_OPENSHIFT_API").rstrip("/")
    user, pw, token = _env("WXD_OC_USER") or "kubeadmin", _env("WXD_OC_PASSWORD"), _env("WXD_OC_TOKEN")
    if not api:
        return None, "WXD_OPENSHIFT_API is not set in .env"
    KUBECONFIG.parent.mkdir(parents=True, exist_ok=True)
    if not token and pw in _PLACEHOLDERS and not KUBECONFIG.is_file():   # nothing to try: no network
        return None, "WXD_OC_PASSWORD in .env is empty or still the placeholder"
    # Every step below (certificate read, OAuth discovery, oc whoami) waits 30-60 s on an
    # unreachable API; one connect says so in seconds. Not behind a proxy: oc goes through it.
    if not any(os.environ.get(k) for k in ("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy")):
        host, port = _host_port(api, 6443)
        try:
            socket.create_connection((host, port), timeout=8).close()
        except OSError as exc:
            return None, (f"OpenShift API {host}:{port} not reachable ({exc.strerror or exc}) - "
                          "check VPN / network and WXD_OPENSHIFT_API in .env")
    try:
        # A kubeconfig from the old `oc login --insecure-skip-tls-verify` is replaced by a pinned
        # one as soon as a CA is obtainable; while none is, it is still used.
        if KUBECONFIG.is_file() and not (_insecure_kubeconfig() and api_ca(api)):
            srv = _run(["oc", "whoami", "--show-server"])
            who = _run(["oc", "whoami"])
            if srv.returncode == 0 and srv.stdout.strip().rstrip("/") == api and who.returncode == 0:
                return str(KUBECONFIG), ""
        if not token and pw in _PLACEHOLDERS:
            return None, "WXD_OC_PASSWORD in .env is empty or still the placeholder"
        return login(api, user, pw, token)
    except OcTimeout as exc:
        return None, str(exc)
    except subprocess.TimeoutExpired as exc:      # openssl / anything not routed through _run
        return None, (f"login to {api} timed out after {exc.timeout:g}s ({exc.cmd[0] if exc.cmd else '?'}) "
                      "- check VPN / network and WXD_OPENSHIFT_API in .env")
    except (OSError, ValueError) as exc:
        return None, f"oc login failed: {exc}"


def use() -> str:
    """Point this process (and its children) at the .env login. Returns '' or the reason it is unusable."""
    path, why = ensure()
    os.environ["KUBECONFIG"] = path or str(UNUSABLE)
    return why


def use_existing() -> str:
    """Point this process at the private kubeconfig WITHOUT logging in (for --no-oc-login): the
    existing .state/kubeconfig when there is one, else the unusable sentinel. Returns the path."""
    os.environ["KUBECONFIG"] = str(KUBECONFIG if KUBECONFIG.is_file() else UNUSABLE)
    return os.environ["KUBECONFIG"]


if __name__ == "__main__":
    p, w = ensure()
    if p and "--kubeconfig" in sys.argv:
        print(p)
    elif not p:
        print(w, file=sys.stderr)
    sys.exit(0 if p else 1)
