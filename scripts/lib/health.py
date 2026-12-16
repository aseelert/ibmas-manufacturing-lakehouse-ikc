"""Read-only probes shared by `bin/demo status` and `bin/demo preflight`.

Stdlib only, so it runs under any python3 — before .venv exists, and inside the
run-all gate that decides whether a container runtime is there at all. Nothing
here writes anything: a probe is a process `info` call, an HTTP GET or a local
decode of a token the caller already holds.

  probe_runtime()   docker (OrbStack / Docker Desktop / Colima) or podman:
                    installed, daemon answering, how fast, compose present
  http_probe()      one GET -> status, latency, a body prefix; never raises
  token_seconds_left()   JWT `exp` read locally (the token is never sent anywhere)

TLS: callers pass the value of ``lib.tls.verify()`` (a CA bundle path, True for
the OS store, or False) — see scripts/lib/tls.py.
"""
from __future__ import annotations

import base64
import json
import os
import shutil
import ssl
import subprocess
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field


# ── container runtime ───────────────────────────────────────────────────────
@dataclass
class RuntimeProbe:
    """What `probe_runtime` found. `ok` means: a CLI is chosen and its daemon answered."""
    bin: str = ""                    # chosen CLI ("" = none usable)
    label: str = ""                  # "docker (OrbStack)"
    installed: list[str] = field(default_factory=list)
    forced: str = ""                 # DEMO_CONTAINER_CLI, when set
    ms: int = 0                      # latency of the daemon's `info`
    compose: bool = False
    problem: str = ""                # why `ok` is False, in one line
    fix: str = ""                    # what to run / start

    @property
    def ok(self) -> bool:
        return bool(self.bin)


def _run(cmd: list[str], timeout: float) -> tuple[int, str, bool]:
    """(returncode, stdout+stderr, timed_out). Never raises."""
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout or "") + (p.stderr or ""), False
    except subprocess.TimeoutExpired:
        return 124, "", True
    except OSError as e:
        return 127, str(e), False


def probe_runtime(timeout: float = 6.0) -> RuntimeProbe:
    """Same choice as scripts/cli/runtime.sh (DEMO_CONTAINER_CLI forces one, else the
    first of docker, podman whose daemon answers) — but each call is bounded, so a
    wedged daemon is reported instead of hanging the caller."""
    p = RuntimeProbe(forced=os.environ.get("DEMO_CONTAINER_CLI", "").strip())
    t_start, budget = time.monotonic(), timeout * 2     # every call after `info` shares this budget
    cands = [p.forced] if p.forced else ["docker", "podman"]
    p.installed = [c for c in cands if shutil.which(c)]
    notes: list[str] = []
    for c in p.installed:
        t0 = time.monotonic()
        rc, out, timed_out = _run([c, "info"], timeout)
        if rc == 0:
            p.bin, p.ms = c, int((time.monotonic() - t0) * 1000)
            break
        if timed_out:
            notes.append(f"{c} installed but its daemon did not answer within {timeout:g}s")
        else:
            tail = next((ln.strip() for ln in reversed(out.splitlines()) if ln.strip()), "")
            notes.append(f"{c} installed but its daemon is not running"
                         + (f" ({tail[:70].rstrip()}…)" if len(tail) > 70 else f" ({tail})" if tail else ""))
    if not p.bin:
        if p.forced and not p.installed:
            p.problem = f"DEMO_CONTAINER_CLI={p.forced} but `{p.forced}` is not installed"
            p.fix = f"install {p.forced}, or unset DEMO_CONTAINER_CLI"
        elif not p.installed:
            p.problem = "neither docker nor podman is installed"
            p.fix = "install OrbStack (or Docker Desktop / podman)"
        else:
            p.problem = "; ".join(notes)
            p.fix = ("`podman machine start`" if p.installed[0] == "podman" else
                     "start OrbStack / Docker Desktop / Colima (open the app)")
        return p
    left = lambda: max(0.5, budget - (time.monotonic() - t_start))  # noqa: E731 — one budget for all calls
    low = (_run([p.bin, "info", "--format", "{{.OperatingSystem}}"], left())[1] + " "
           + _run([p.bin, "context", "show"], left())[1]).lower()
    p.label = p.bin + (" (OrbStack)" if "orbstack" in low else
                       " (Docker Desktop)" if "docker desktop" in low or "desktop-linux" in low else
                       " (Colima)" if "colima" in low else "")
    p.compose = _run([p.bin, "compose", "version"], left())[0] == 0
    if not p.compose:
        p.problem, p.fix = (f"`{p.bin} compose` is missing",
                            "install the compose plugin (OrbStack / Docker Desktop include it)")
    return p


# ── HTTP ────────────────────────────────────────────────────────────────────
@dataclass
class Probe:
    """One HTTP answer. status 0 = unreachable, -1 = TLS failure."""
    status: int = 0
    ms: int = 0
    body: str = ""
    error: str = ""


def ssl_context(verify: "bool | str") -> ssl.SSLContext:
    if verify is False:
        ctx = ssl.create_default_context()
        ctx.check_hostname, ctx.verify_mode = False, ssl.CERT_NONE
        return ctx
    if isinstance(verify, str):
        return ssl.create_default_context(cafile=verify)
    return ssl.create_default_context()


def http_probe(url: str, *, headers: "dict[str, str] | None" = None, timeout: float = 5.0,
               verify: "bool | str" = True, method: str = "GET",
               data: "bytes | None" = None, max_body: int = 200_000) -> Probe:
    """One request. Redirects are not followed (a 302 to a login page is an answer)."""
    class _NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *a, **k):  # noqa: D401, ANN002
            return None

    req = urllib.request.Request(url, headers=headers or {}, method=method, data=data)
    opener = urllib.request.build_opener(
        _NoRedirect, urllib.request.HTTPSHandler(context=ssl_context(verify)))
    t0 = time.monotonic()
    out = Probe()
    try:
        with opener.open(req, timeout=timeout) as r:
            out.status = r.status
            out.body = r.read(max_body).decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        out.status = e.code
        e.close()
    except ssl.SSLError as e:
        out.status, out.error = -1, f"TLS: {e}"
    except (urllib.error.URLError, OSError, TimeoutError) as e:
        reason = getattr(e, "reason", e)
        out.status = -1 if isinstance(reason, ssl.SSLError) else 0
        out.error = ("TLS: " if out.status == -1 else "") + str(reason)
    out.ms = int((time.monotonic() - t0) * 1000)
    return out


# ── tokens ──────────────────────────────────────────────────────────────────
def jwt_claims(token: str) -> dict:
    """Payload of a JWT, decoded locally and unverified (we only read our own token)."""
    try:
        seg = token.split(".")[1]
        seg += "=" * (-len(seg) % 4)
        data = json.loads(base64.urlsafe_b64decode(seg).decode("utf-8"))
        return data if isinstance(data, dict) else {}
    except (IndexError, ValueError, UnicodeDecodeError):
        return {}


def token_seconds_left(token: str, now: "float | None" = None) -> "float | None":
    """Seconds until the JWT's `exp` (negative = expired); None when it has no exp."""
    exp = jwt_claims(token).get("exp")
    try:
        return float(exp) - (time.time() if now is None else now)
    except (TypeError, ValueError):
        return None


def fmt_span(seconds: float) -> str:
    """'11h 24m', '5m 03s', '42s' — absolute value; the caller says 'left' or 'ago'."""
    s = int(abs(seconds))
    if s >= 86400:
        return f"{s // 86400}d {s % 86400 // 3600}h"
    if s >= 3600:
        return f"{s // 3600}h {s % 3600 // 60:02d}m"
    if s >= 60:
        return f"{s // 60}m {s % 60:02d}s"
    return f"{s}s"
