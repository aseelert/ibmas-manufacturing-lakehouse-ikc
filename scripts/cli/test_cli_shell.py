"""Offline tests for the bash side of bin/demo (scripts/cli/*.sh and friends).

Every test drives the real shell code through bash — the PATH bash (5.x) and,
where present, macOS /bin/bash 3.2 — against a scratch REPO_ROOT whose scripts/
is a symlink to this checkout. Nothing here reaches a cluster, MinIO or Docker:
external CLIs (oc, stat, prestodb) are fakes, history is off (DEMO_NO_HISTORY=1),
and the real .env, .state/ and logs/ are never touched.

    .venv/bin/python -m pytest -q scripts/cli/test_cli_shell.py
"""
from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
CLI = REPO / "scripts" / "cli"
BASHES = [b for b in (shutil.which("bash"), "/bin/bash") if b and os.path.exists(b)]
BASHES = list(dict.fromkeys(BASHES))
MODULES = ["runtime", "common", "help", "setup", "services", "governance", "datastage",
           "tools", "rotate", "data", "kafka", "run_all", "reset", "menu"]


def _root(tmp_path: Path) -> Path:
    """A scratch repo root: scripts/ links to the real one, everything else is empty."""
    root = tmp_path / "repo"
    root.mkdir()
    (root / "scripts").symlink_to(REPO / "scripts")
    (root / "docker").symlink_to(REPO / "docker")      # common.sh reads the compose file's name:
    return root


def _env(root: Path, **extra: str) -> dict:
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("WXD_", "DEMO_", "OPENLINEAGE", "CTR_", "OM_", "MB_"))}   # MB_: another test module
    # imports emit_openlineage, which loads the real .env (MB_SETUP_PASSWORD) into os.environ; a shell that
    # inherits it takes the "given on the command line" early return and the Metabase tests fail.
    env.update(DEMO_NO_HISTORY="1", DEMO_COLOR="0", NO_COLOR="1", DEMO_ASCII="1",
               DEMO_TIMESTAMPS="0", TMPDIR=str(root.parent), HOME=str(root.parent))
    env.update(extra)
    return env


def run_bash(bash: str, root: Path, body: str, *, env: dict | None = None,
             stdin: str | None = None, timeout: int = 60) -> subprocess.CompletedProcess:
    """Source every bin/demo module (like bin/demo does) into a strict shell, then run body."""
    prelude = "set -euo pipefail\n"
    prelude += f'REPO_ROOT="{root}"; VENV="$REPO_ROOT/.venv"; PYTHON="$VENV/bin/python3"\n'
    prelude += f'DEMO_SELF="{REPO / "bin" / "demo"}"\n'
    prelude += "".join(f'source "{CLI}/{m}.sh"\n' for m in MODULES)
    return subprocess.run([bash, "-c", prelude + textwrap.dedent(body)], cwd=root,
                          env=env if env is not None else _env(root), text=True,
                          input=stdin if stdin is not None else "", capture_output=True,
                          timeout=timeout)


bash_params = pytest.mark.parametrize("bash", BASHES)


# --------------------------------------------------------------------------- _mtime
@bash_params
def test_mtime_newest_digits_only(bash, tmp_path):
    root = _root(tmp_path)
    a, b = root / "a", root / "b"
    a.write_text("a"); b.write_text("b")
    os.utime(a, (1_000_000_000, 1_000_000_000))
    os.utime(b, (1_500_000_000, 1_500_000_000))
    r = run_bash(bash, root, f'_mtime "{a}" "{b}" "{root}/missing"; echo "[$(_mtime "{root}/missing")]"')
    assert r.returncode == 0, r.stderr
    assert r.stdout.splitlines() == ["1500000000", "[]"]


@bash_params
def test_mtime_gnu_stat_never_leaks_text(bash, tmp_path):
    """GNU stat reads `-f %m` as a file-system query and prints a block of text:
    the helper must probe the flavour and print digits only (it used to abort run-all)."""
    root = _root(tmp_path)
    fake = tmp_path / "gnubin"
    fake.mkdir()
    (fake / "stat").write_text(textwrap.dedent("""\
        #!/bin/sh
        if [ "$1" = "-c" ]; then shift 2; for f in "$@"; do [ -e "$f" ] && echo 1700000000; done; exit 0; fi
        echo "  File: \\"$3\\""; echo "    ID: 0 Namelen: 255 Type: apfs"; exit 1
        """))
    (fake / "stat").chmod(0o755)
    f = root / "x"; f.write_text("x")
    env = _env(root, PATH=f"{fake}:{os.environ['PATH']}")
    r = run_bash(bash, root, f'''
        _mtime "{f}" >/dev/null; echo "flavour=$_MTIME_FLAVOUR"
        v="$(_mtime "{f}")"; echo "v=$v"
        _is_uint "$v" && [[ "$v" -gt 5 ]] && echo numeric-ok''', env=env)
    assert r.returncode == 0, r.stderr
    # the BSD branch would have read the fake's text block (filtered to nothing)
    assert "v=1700000000" in r.stdout and "flavour=gnu" in r.stdout and "numeric-ok" in r.stdout


# --------------------------------------------------------------------------- .env mode
@bash_params
def test_env_secure_tightens_loose_env(bash, tmp_path):
    root = _root(tmp_path)
    envf = root / ".env"
    envf.write_text("WXD_SCHEMA=dbt_lh\n")
    envf.chmod(0o644)
    r = run_bash(bash, root, "_require_env; _load_env; echo done")
    assert r.returncode == 0, r.stderr
    assert stat.S_IMODE(envf.stat().st_mode) == 0o600
    assert r.stderr.count("readable by other users") == 1          # once per process
    r2 = run_bash(bash, root, "_require_env; echo done")
    assert "readable by other users" not in r2.stderr               # 0600 stays silent


@bash_params
def test_require_env_hint_has_chmod(bash, tmp_path):
    r = run_bash(bash, _root(tmp_path), "_require_env")
    assert r.returncode == 1
    assert "cp .env.example .env && chmod 600 .env" in r.stderr


# --------------------------------------------------------------------------- log mask
def _fake(*parts):
    """Assemble a fake secret at runtime: the literals never appear in the source, so secret
    scanners (and humans grepping) do not mistake the fixtures for real credentials."""
    return "".join(parts)


_V1, _V2, _V3 = _fake("ab", "cd", "ef", "gh", "ij", "kl"), _fake("pa ", "ss ", "wo ", "rd"), _fake("se", "kr", "et", "-1", "23")
_V4, _V5, _V6 = _fake("to", "k-", "to", "k-", "to", "k"), _fake("fe", "rn", "et", "fe", "rn", "et"), _fake("AK", "IA", "TEST", "0000")
_V7, _V8, _V9 = _fake("Y3Bh", "ZG1p", "bjpr", "ZXk="), _fake("a", ".", "b", ".", "c"), _fake("hun", "ter", "2hu", "nter")
_V10 = _fake("Y3Bh", "ZG1p", "bjpz", "ZWNy", "ZXRr", "ZXk=")
_JWT = _fake("ey", "Jh", "bGciOi", "JIUzI1") + _fake(".ey", "Jz", "dWIi", "OiIx") + _fake(".sig", "nat", "ure", "xx")
MASK_CASES = [
    ("WXD_API_KEY=" + _V1, _V1),
    ("+ WXD_OC_PASSWORD='" + _V2 + "'", _V2),
    ('{"api_key": "' + _V3 + '", "x": 1}', _V3),
    ('{"access_token":"' + _V4 + '"}', _V4),
    ("OM_FERNET_KEY=" + _V5, _V5),
    ("WXD_OBJECT_STORE_ACCESS_KEY=" + _V6, _V6),
    ("Authorization: ZenApi" + "Key " + _V7, _V7),
    ("Authorization: Bear" + "er " + _V8, _V8),
    ("Authorization: Ba" + "sic " + _V10, _V10),
    ("prepare_env.py --cpd-pass" + "word " + _V9, _V9),
    ("token is " + _JWT, _JWT[:16]),
]
KEEP_CASES = [
    "oc: password login to https://api.x:6443 ...",
    "token acquired (812 chars)",
    "key analysis: primary_key order_id, foreign key customer_id",
    "WXD_OBJECT_STORE_ACCESS_KEY_NAME=accesskey",
    "secret [read from secret] platform-auth-idp-credentials",
]


@bash_params
@pytest.mark.parametrize("line,secret", MASK_CASES)
def test_log_filter_masks(bash, tmp_path, line, secret):
    r = run_bash(bash, _root(tmp_path), "_demo_log_filter", stdin=line + "\n")
    assert r.returncode == 0, r.stderr
    assert secret not in r.stdout and "***" in r.stdout


@bash_params
@pytest.mark.parametrize("line", KEEP_CASES)
def test_log_filter_keeps_prose(bash, tmp_path, line):
    r = run_bash(bash, _root(tmp_path), "_demo_log_filter", stdin=line + "\n")
    assert r.stdout.strip() == line


@bash_params
def test_log_filter_masks_env_values_anywhere(bash, tmp_path):
    root = _root(tmp_path)
    _val = _fake("value-", "from-", "env-", "123")
    (root / ".env").write_text("WXD_API_KEY=" + _val + "\nWXD_SCHEMA=dbt_lh\n")
    r = run_bash(bash, root, '_demo_collect_mask; echo "stray ' + _val + ' here" | _demo_log_filter')
    assert _val not in r.stdout and "stray *** here" in r.stdout


# --------------------------------------------------------------------------- run lock
@bash_params
def test_lock_refused_with_75_while_holder_alive(bash, tmp_path):
    root = _root(tmp_path)
    holder = subprocess.Popen(["sleep", "30"])
    try:
        lock = root / ".state" / "demo.lock"
        lock.mkdir(parents=True)
        (lock / "owner").write_text(f"pid={holder.pid}\ncmd=run-all\nstarted=now\nlog=\nstage=dbt\n")
        r = run_bash(bash, root, "_demo_lock_acquire governance; echo acquired")
        assert r.returncode == 75, (r.returncode, r.stderr)
        assert "another bin/demo run-all" in r.stderr and "stage dbt" in r.stderr
        r = run_bash(bash, root, "_demo_lock_precheck; echo after")
        assert r.returncode == 75 and "after" not in r.stdout
        # a child riding on the holder's lock is not refused
        r = run_bash(bash, root, "_demo_lock_precheck; echo after",
                     env=_env(root, DEMO_LOCK_HELD=str(holder.pid)))
        assert r.returncode == 0 and "after" in r.stdout
    finally:
        holder.kill()


@bash_params
def test_lock_stale_takeover(bash, tmp_path):
    root = _root(tmp_path)
    dead = subprocess.Popen(["true"]); dead.wait()
    lock = root / ".state" / "demo.lock"
    lock.mkdir(parents=True)
    (lock / "owner").write_text(f"pid={dead.pid}\ncmd=dbt\nstarted=x\nlog=\nstage=\n")
    r = run_bash(bash, root, '_demo_lock_acquire reset; echo "pid=$(_demo_lock_field pid) me=$$"; _demo_lock_release; '
                             '[[ -d .state/demo.lock ]] && echo still || echo released')
    assert r.returncode == 0, r.stderr
    assert "took over a stale run lock" in r.stderr
    pid_line = next(line for line in r.stdout.splitlines() if line.startswith("pid="))
    assert pid_line.split()[0][4:] == pid_line.split()[1][3:]
    assert "released" in r.stdout and not (root / ".state" / "demo.lock.takeover").exists()


def _repo_env(tmp_path: Path, **extra: str) -> dict:
    env = _env(tmp_path, **extra)
    env.update(TMPDIR=str(tmp_path), HOME=str(tmp_path))
    return env


def test_bin_demo_unknown_command_exits_2(tmp_path):
    r = subprocess.run([str(REPO / "bin" / "demo"), "no-such-command"], capture_output=True,
                       text=True, timeout=30, env=_repo_env(tmp_path))
    assert r.returncode == 2 and "Unknown command" in r.stderr


def test_bin_demo_env_rejects_setup_only_flag(tmp_path):
    """`env` is prepare_env.py alone: setup's bash flags are a bad option (exit 2) before anything runs."""
    r = subprocess.run([str(REPO / "bin" / "demo"), "env", "--skip-pip"], capture_output=True,
                       text=True, timeout=60, env=_repo_env(tmp_path))
    assert r.returncode == 2 and "unknown option '--skip-pip'" in r.stderr


def test_bin_demo_governance_check_validated_against_check_script(tmp_path):
    r = subprocess.run([str(REPO / "bin" / "demo"), "governance", "check", "--publish-only"],
                       capture_output=True, text=True, timeout=60, env=_repo_env(tmp_path))
    assert r.returncode == 2 and "governance check: unknown option '--publish-only'" in r.stderr


@bash_params
def test_script_flags_never_logs_in(bash, tmp_path):
    """--help introspection of a script with an import-time oc_env.use() must not run oc."""
    fake = tmp_path / "ocbin"; fake.mkdir()
    calls = tmp_path / "oc-calls.log"
    (fake / "oc").write_text(f"#!/bin/sh\necho \"$*\" >> {calls}\nexit 1\n")
    (fake / "oc").chmod(0o755)
    kc = REPO / ".state" / "kubeconfig"
    before = kc.stat().st_mtime if kc.exists() else None
    env = _repo_env(tmp_path, PATH=f"{fake}:{os.environ['PATH']}")
    r = subprocess.run([bash, "-c", f'set -euo pipefail; REPO_ROOT="{REPO}"; PYTHON="{REPO}/.venv/bin/python3"; '
                        f'source "{CLI}/help.sh"; _script_flags scripts/governance/provision_reporting_pg.py'],
                       env=env, text=True, capture_output=True, timeout=120)
    assert r.returncode == 0, r.stderr
    assert "--drop" in r.stdout.split()
    assert not calls.exists() or calls.read_text() == ""
    assert (kc.stat().st_mtime if kc.exists() else None) == before


@bash_params
def test_script_flags_drops_wrapped_fragments(bash, tmp_path):
    """argparse wraps help at hyphens; a fragment like '--mark-' must not become an allowed flag
    (argparse would prefix-match it to the real one). A flag named only in help prose is not
    the script's either."""
    root = tmp_path / "repo"; root.mkdir()
    (root / "fake.py").write_text(textwrap.dedent("""\
        import argparse
        p = argparse.ArgumentParser(description="what `bin/demo run-all --prose-in-description` shows",
                                    epilog="use bin/demo setup --prose-in-epilog instead")
        p.add_argument("--mark-owned-objects-now", action="store_true",
                       help="claim them; see also --mark-owned-objects-now and --refresh-the-credentials-later")
        p.add_argument("--refresh-the-credentials-later", action="store_true",
                       help="see bin/demo token --prose-in-help")
        p.add_argument("-y", "--yes", action="store_true")
        p.parse_args()
    """))
    # a narrow terminal makes the unfixed scrape see "--mark-" / "--refresh-the-" fragments
    env = _repo_env(tmp_path, COLUMNS="30")
    r = subprocess.run([bash, "-c", f'set -euo pipefail; REPO_ROOT="{root}"; PYTHON="{sys.executable}"; '
                        f'source "{CLI}/help.sh"; _script_flags fake.py'],
                       env=env, text=True, capture_output=True, timeout=60)
    assert r.returncode == 0, r.stderr
    flags = r.stdout.split()
    assert {"--mark-owned-objects-now", "--refresh-the-credentials-later", "-y", "--yes", "-h",
            "--help"} <= set(flags), flags
    assert not [f for f in flags if f.endswith("-") or "prose" in f], flags


# --------------------------------------------------------------------------- run-all
RUNALL_STUBS = """
calls="$REPO_ROOT/calls.log"
cmd_preflight() { echo "preflight $*" >> "$calls"; return 0; }
_preflight_cpd() { :; }
cmd_catalog() { echo "catalog $*" >> "$calls"; case " $* " in *" --dsd-only "*) return 0 ;; esac; return "${CAT_RC:-0}"; }
cmd_dbt() { echo "dbt $*" >> "$calls"; }
cmd_governance() { echo "governance" >> "$calls"; }
cmd_reporting_db() { echo "reporting $*" >> "$calls"; return 0; }
_ra_lineage_reemit() { echo "reemit" >> "$calls"; }
"""


def _ra_root(tmp_path: Path, env_text: str | None = "WXD_SCHEMA=dbt_lh\n") -> Path:
    root = _root(tmp_path)
    if env_text is not None:
        (root / ".env").write_text(env_text)
        (root / ".env").chmod(0o600)
    return root


@bash_params
@pytest.mark.parametrize("rc,expect_rc,status", [(0, 0, "ok"), (3, 0, "warn"), (4, 0, "warn"), (1, 1, None)])
def test_run_all_catalog_strict_codes(bash, tmp_path, rc, expect_rc, status):
    root = _ra_root(tmp_path)
    r = run_bash(bash, root, RUNALL_STUBS + "cmd_run_all --only catalog --skip-preflight --no-preflight",
                 env=_env(root, CAT_RC=str(rc)))
    assert r.returncode == expect_rc, r.stderr[-2000:]
    calls = (root / "calls.log").read_text()
    assert "catalog --strict --run --no-deep-keys --refresh-credentials" in calls
    if status == "warn":
        assert "recorded as warn" in r.stderr and "finished with warnings" in r.stderr
    if rc == 3:
        assert "still running" in r.stderr
    if rc == 4:
        assert "finished with problems" in r.stderr
    assert "reemit" not in calls      # dbt did not run, and no Manta state says otherwise


@bash_params
def test_run_all_dbt_precreates_dsd_and_catalog_reemits(bash, tmp_path):
    root = _ra_root(tmp_path, "WXD_SCHEMA=dbt_lh\nOPENLINEAGE_MANTA_URL=https://manta.example\n")
    r = run_bash(bash, root, RUNALL_STUBS + "cmd_run_all --only dbt,catalog --skip-preflight --no-preflight")
    assert r.returncode == 0, r.stderr[-2000:]
    calls = (root / "calls.log").read_text().splitlines()
    assert calls.index("catalog --dsd-only") < next(i for i, c in enumerate(calls) if c.startswith("dbt run"))
    assert calls[-1] == "reemit"
    # with WXD_DSD_ID in .env the DSD is known: no extra CPD write before dbt
    (root / ".env").write_text("OPENLINEAGE_MANTA_URL=https://manta.example\nWXD_DSD_ID=abc\n")
    (root / "calls.log").unlink()
    r = run_bash(bash, root, RUNALL_STUBS + "cmd_run_all --only dbt --skip-preflight --no-preflight")
    assert "catalog --dsd-only" not in (root / "calls.log").read_text()


@bash_params
def test_run_all_reemits_when_last_manta_emit_failed(bash, tmp_path):
    root = _ra_root(tmp_path, "OPENLINEAGE_MANTA_URL=https://manta.example\nWXD_DSD_ID=x\n")
    (root / ".state").mkdir()
    (root / ".state" / "lineage.json").write_text(json.dumps(
        {"backends": {"manta": {"outcome": "skipped", "reason": "DSD missing"}}}))
    r = run_bash(bash, root, RUNALL_STUBS + "cmd_run_all --only catalog --skip-preflight --no-preflight")
    assert r.returncode == 0, r.stderr[-1500:]
    assert "reemit" in (root / "calls.log").read_text()
    (root / ".state" / "lineage.json").write_text(json.dumps({"backends": {"manta": {"outcome": "ok"}}}))
    (root / "calls.log").unlink()
    run_bash(bash, root, RUNALL_STUBS + "cmd_run_all --only catalog --skip-preflight --no-preflight")
    assert "reemit" not in (root / "calls.log").read_text()


@bash_params
def test_lineage_reemit_without_run_results_skips(bash, tmp_path):
    root = _ra_root(tmp_path)
    r = run_bash(bash, root, "OPENLINEAGE_MANTA_URL=https://m _ra_lineage_reemit; echo rc=$?")
    assert "rc=0" in r.stdout and "no target/run_results.json" in r.stderr


@bash_params
def test_run_all_without_env_stops_before_banner(bash, tmp_path):
    root = _ra_root(tmp_path, env_text=None)
    r = run_bash(bash, root, RUNALL_STUBS + "cmd_run_all --only governance --skip-preflight")
    assert r.returncode == 1
    assert "only the setup stage creates it" in r.stderr and "run-all ·" not in r.stderr
    r = run_bash(bash, root, RUNALL_STUBS + "cmd_run_all --only setup --skip-preflight")
    assert r.returncode == 1 and "no terminal for setup's first-run wizard" in r.stderr


@bash_params
def test_run_all_passes_docker_to_preflight(bash, tmp_path):
    root = _ra_root(tmp_path)
    r = run_bash(bash, root, RUNALL_STUBS + """
        _ra_gate_runtime() { :; }
        cmd_docker() { echo docker >> "$calls"; }
        _ctr_ok() { return 0; }
        cmd_run_all --only docker,governance""")
    assert r.returncode == 0, r.stderr[-1500:]
    pre = [c for c in (root / "calls.log").read_text().splitlines() if c.startswith("preflight")]
    assert pre and "--stages docker,governance" in pre[0]


# --------------------------------------------------------------------------- reset probe
FAKE_PC = '''
import os
TARGET_CATALOG_NAME = PROJECT_NAME = CONNECTION_NAME = DSD_NAME = ""
def _build_names():
    global TARGET_CATALOG_NAME, PROJECT_NAME, CONNECTION_NAME, DSD_NAME
    TARGET_CATALOG_NAME, PROJECT_NAME = "cat", "proj"
    CONNECTION_NAME, DSD_NAME = "con", "dsd"
def _demo_name(): return "demo"
def _ssl_verify(): return True
def resolve_token(**kw): return "tok"
class R:
    def __init__(self, code, body): self.status_code, self._b = code, body
    def json(self): return self._b
class CPD:
    def __init__(self, *a): pass
    @staticmethod
    def ok(r): return r is not None and 200 <= r.status_code < 300
    def request(self, m, p, **kw): return R(200, {})
    def post(self, p, json=None): return R(200, {"rows": []})
SCEN = os.environ.get("SCEN", "")
OURS = "[owner:demo]"
def is_ours(desc, legacy=(), generator=None):
    d = desc or ""
    return OURS in d or any(s in d for s in legacy)
def catalog_is_ours(c): return is_ours(c["entity"].get("description"))
def find_catalog(api, n):
    return {"entity": {"description": "foreign"}} if SCEN == "foreign" else None
def find_project_obj(api, n):
    if SCEN == "ours": return {"entity": {"description": OURS}}
    if SCEN == "503": raise RuntimeError("project lookup failed — HTTP 503")
    return None
def platform_catalog_guid(api): return "plat"
def find_connection_obj(api, n, catalog_id=""):
    if n == "ibmas-reporting-postgres-con" and SCEN == "foreign":
        return {"entity": {"description": "reporting data mart of the sibling demo"}}
    if n == "ibmas-reporting-postgres-con" and SCEN == "legacy":
        return {"entity": {"description": "created by scripts/governance/provision_reporting_pg.py"}}
    return None
def find_dsd_obj(api, n, pl):
    if n.endswith("Native Lineage Probe") and SCEN in ("foreign", "probe"): return {"metadata": {}}
    if n.endswith("Native Lineage Probe") and SCEN == "probe-new":
        return {"metadata": {"description": "for the native Manta lineage scan"}}
    return None
if os.environ.get("PC_NAMES") == "1":       # the version that drops the probe DSD (lib/names.py)
    DATASTAGE_PROBE_LEGACY_MARKERS = ("native Manta lineage scan",)
    def datastage_probe_dsd_name(): return "demo - DataStage Native Lineage Probe"
'''


def _probe_root(tmp_path: Path) -> Path:
    root = tmp_path / "probe"
    (root / "scripts" / "lib").mkdir(parents=True)
    (root / "scripts" / "governance").mkdir(parents=True)
    (root / "scripts" / "lib" / "__init__.py").write_text("")
    (root / "scripts" / "lib" / "tls.py").write_text("def init(): pass\ndef verify(label=''): return True\n")
    (root / "scripts" / "governance" / "provision_cpd_catalog.py").write_text(FAKE_PC)
    # never imported by the probe: importing it would raise
    (root / "scripts" / "governance" / "provision_reporting_pg.py").write_text(
        'raise SystemExit("imported!")\n'
        'PG_LEGACY_MARKERS = ("scripts/governance/provision_reporting_pg.py",)\n'
        'NS_OWNER_LABEL = "app.kubernetes.io/part-of"\nNS_OWNER_VALUE = "ibmas-lakehouse-demo"\n')
    probe = (CLI / "reset.sh").read_text()
    body = probe.split("<<'PYCHECK' 2>/dev/null\n", 1)[1].split("\nPYCHECK\n", 1)[0]
    (root / "probe.py").write_text(body)
    fake = root / "bin"; fake.mkdir()
    (fake / "oc").write_text('#!/bin/sh\n[ -n "$NS_LABEL" ] && { printf %s "$NS_LABEL"; exit 0; }\n'
                             'echo "Error from server (NotFound): namespaces \\"cpd-postgres\\" not found" >&2; exit 1\n')
    (fake / "oc").chmod(0o755)
    return root


@pytest.mark.parametrize("scen,ns,expect", [
    ("", "", "CLEAN"),
    ("ours", "", "LEFT project"),
    ("foreign", "", "CLEAN; kept, not ours: catalog, postgres connection; note: DataStage probe DSD"),
    ("probe", "ibmas-lakehouse-demo", "LEFT namespace cpd-postgres; note: DataStage probe DSD"),
    ("", "someone-else", "CLEAN; kept, not ours: namespace cpd-postgres"),
    ("legacy", "", "LEFT postgres connection"),          # PG_LEGACY_MARKERS, read with ast
    ("503", "", "UNKNOWN project (RuntimeError"),
    # provision_cpd_catalog.py that drops the probe DSD (lib/names.py): then it is a leftover
    ("probe-new:1", "", "LEFT DataStage probe DSD"),
    ("probe:1", "", "CLEAN; kept, not ours: DataStage probe DSD"),
])
def test_reset_probe_ownership(tmp_path, scen, ns, expect):
    root = _probe_root(tmp_path)
    scen, _, names = scen.partition(":")
    env = _env(root, SCEN=scen, NS_LABEL=ns, RS_PROBE="catalog,project", PC_NAMES=names,
               PATH=f"{root / 'bin'}:{os.environ['PATH']}", WXD_CPD_HOST="cpd.example")
    r = subprocess.run([sys.executable, "probe.py"], cwd=root, env=env, text=True,
                       capture_output=True, timeout=60)
    verdict = r.stdout.strip().splitlines()[-1]
    assert verdict.startswith(expect), (verdict, r.stderr[-500:])
    assert "imported!" not in r.stdout + r.stderr


@bash_params
def test_reset_tmp_sweep_lists_secret_leftovers(bash, tmp_path):
    root = _root(tmp_path)
    tmpdir = tmp_path / "tmpdir"; tmpdir.mkdir()
    (tmpdir / "ol_manta_abc.yaml").write_text("apiKey: x")
    live = tmpdir / "om-ingest.LIVE"; live.mkdir()
    old = tmpdir / "om-ingest.OLD"; old.mkdir()
    os.utime(old, (time.time() - 7200, time.time() - 7200))
    r = run_bash(bash, root, "_reset_tmp_globs", env=_env(root, TMPDIR=str(tmpdir)))
    out = r.stdout.splitlines()
    assert str(tmpdir / "ol_manta_abc.yaml") in out
    assert str(old) in out and str(live) not in out
    assert "/tmp/ol_manta_*.yaml" in out and "/tmp/*-ingestion-rendered.yaml" in out


# --------------------------------------------------------------------------- ops scripts
def _wkc_root(tmp_path: Path, use_fdb: str) -> tuple[Path, dict, Path]:
    root = tmp_path / "wkc"
    (root / "scripts" / "ops").mkdir(parents=True)
    shutil.copy(REPO / "scripts" / "ops" / "check-wkc-lineage-config.sh", root / "scripts" / "ops")
    fake = root / "bin"; fake.mkdir()
    calls = root / "oc.log"
    (fake / "oc").write_text(textwrap.dedent(f"""\
        #!/bin/sh
        echo "$*" >> {calls}
        case "$*" in
          whoami*--show-server*) echo https://api.example:6443 ;;
          whoami*) echo kube:admin ;;
          *useFDB*) [ "{use_fdb}" = FAIL ] && exit 1; printf %s "{use_fdb}" ;;
          *enableKnowledgeGraph*) [ "{use_fdb}" = FAIL ] && exit 1; printf true ;;
          *neo4jcluster*) printf Running ;;
          *wkcStatus*) printf Completed ;;
          patch*) exit 0 ;;
        esac
        """))
    (fake / "oc").chmod(0o755)
    env = _env(root, PATH=f"{fake}:{os.environ['PATH']}", KUBECONFIG=str(root / "kc"))
    return root, env, calls


@pytest.mark.parametrize("use_fdb,args,rc,patched", [
    ("false", [], 0, False),
    ("true", [], 1, False),
    ("true", ["--check"], 1, False),
    ("FAIL", ["--fix"], 2, False),
    ("true", ["--bogus"], 2, False),
])
def test_wkc_check_never_patches_without_fix(tmp_path, use_fdb, args, rc, patched):
    root, env, calls = _wkc_root(tmp_path, use_fdb)
    r = subprocess.run(["bash", "scripts/ops/check-wkc-lineage-config.sh", *args], cwd=root, env=env,
                       text=True, capture_output=True, timeout=60)
    assert r.returncode == rc, r.stdout + r.stderr
    log = calls.read_text() if calls.exists() else ""
    assert ("patch" in log) == patched


def test_wkc_fix_patches(tmp_path):
    root, env, calls = _wkc_root(tmp_path, "true")
    r = subprocess.run(["bash", "scripts/ops/check-wkc-lineage-config.sh", "--fix"], cwd=root, env=env,
                       text=True, capture_output=True, timeout=120)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "patch wkc wkc-cr" in calls.read_text() and "cluster: https://api.example:6443" in r.stdout


FAKE_PRESTO = '''
import json, os
STATE = os.environ["FAKE_PRESTO_STATE"]
def _load(): return json.load(open(STATE))
def _save(d): json.dump(d, open(STATE, "w"))
class auth:
    class BasicAuthentication:
        def __init__(self, *a): pass
class _Cur:
    def __init__(self): self.rows = []
    def execute(self, sql):
        d = _load(); d["sql"].append(sql)
        if sql.startswith("SHOW SCHEMAS"): self.rows = [[s] for s in d["schemas"]]
        elif sql.startswith("SHOW TABLES"): self.rows = [[t] for t in d["tables"]]
        elif sql.startswith("DROP SCHEMA"): d["schemas"] = [s for s in d["schemas"] if s != d["target"]]
        _save(d)
    def fetchall(self): return self.rows
class _Conn:
    class _S: verify = True
    _http_session = _S()
    def cursor(self): return _Cur()
class dbapi:
    @staticmethod
    def connect(**kw): return _Conn()
'''


def _drop_root(tmp_path: Path, schemas: list[str]) -> tuple[Path, dict, Path]:
    root = tmp_path / "ds"
    (root / "scripts" / "ops").mkdir(parents=True)
    (root / "scripts" / "lib").mkdir(parents=True)
    shutil.copy(REPO / "scripts" / "ops" / "drop_schema.sh", root / "scripts" / "ops")
    (root / "scripts" / "lib" / "__init__.py").write_text("")
    (root / "scripts" / "lib" / "tls.py").write_text("def init(): pass\ndef verify(label=''): return True\n")
    (root / ".venv" / "bin").mkdir(parents=True)
    (root / ".venv" / "bin" / "python").symlink_to(sys.executable)
    (root / ".env").write_text("WXD_SCHEMA=mydemo\nWXD_HOST=presto.example\nWXD_API_KEY=k\n")
    fakemods = root / "fakemods"; fakemods.mkdir()
    (fakemods / "prestodb.py").write_text(FAKE_PRESTO)
    state = root / "presto.json"
    state.write_text(json.dumps({"schemas": schemas, "tables": ["raw_a", "raw_b"],
                                 "target": "mydemo_01_raw", "sql": []}))
    env = _env(root, PYTHONPATH=str(fakemods), FAKE_PRESTO_STATE=str(state))
    return root, env, state


def test_drop_schema_reads_env_prefix_and_needs_yes(tmp_path):
    root, env, state = _drop_root(tmp_path, ["mydemo_01_raw", "mydemo_04_gold"])
    r = subprocess.run(["bash", "scripts/ops/drop_schema.sh"], cwd=root, env=env, text=True,
                       capture_output=True, timeout=60, stdin=subprocess.DEVNULL)
    assert r.returncode == 1 and "without --yes" in r.stderr
    assert "iceberg_data.mydemo_01_raw" in r.stdout          # the .env prefix, not dbt_lh
    assert json.loads(state.read_text())["sql"] == []      # nothing ran


def test_drop_schema_dry_run_and_real_drop(tmp_path):
    root, env, state = _drop_root(tmp_path, ["mydemo_01_raw", "mydemo_04_gold"])
    r = subprocess.run(["bash", "scripts/ops/drop_schema.sh", "--dry-run"], cwd=root, env=env,
                       text=True, capture_output=True, timeout=60, stdin=subprocess.DEVNULL)
    assert r.returncode == 0 and "raw_a, raw_b" in r.stdout
    assert not any(s.startswith("DROP") for s in json.loads(state.read_text())["sql"])
    r = subprocess.run(["bash", "scripts/ops/drop_schema.sh", "--yes"], cwd=root, env=env,
                       text=True, capture_output=True, timeout=60, stdin=subprocess.DEVNULL)
    assert r.returncode == 0, r.stdout + r.stderr
    d = json.loads(state.read_text())
    assert d["schemas"] == ["mydemo_04_gold"]
    assert 'DROP TABLE IF EXISTS iceberg_data."mydemo_01_raw"."raw_a"' in d["sql"]
    assert "verified gone" in r.stdout


def test_drop_schema_absent_is_ok(tmp_path):
    root, env, state = _drop_root(tmp_path, ["mydemo_04_gold"])
    r = subprocess.run(["bash", "scripts/ops/drop_schema.sh", "--yes"], cwd=root, env=env,
                       text=True, capture_output=True, timeout=60, stdin=subprocess.DEVNULL)
    assert r.returncode == 0 and "does not exist" in r.stdout


# --------------------------------------------------------------------------- OM ingestion helpers
def _om_helpers() -> str:
    """dc / dc_exec / put from run-ingestion.sh, verbatim (the script itself needs a live stack)."""
    src = (REPO / "docker" / "openmetadata" / "ingestion" / "run-ingestion.sh").read_text()
    start = src.index("dc() {")
    end = src.index("# health (or plain state")
    return src[start:end]


def _fake_ctr(tmp_path: Path, mode: str) -> Path:
    """A container CLI whose `compose … exec -T svc <cmd…>` runs <cmd…> locally inside
    tmp/container (mode=ok), or drops stdin like a provider that does not pass it (mode=nostdin)."""
    box = tmp_path / "container"; box.mkdir()
    fake = tmp_path / "ctr"
    fake.write_text(textwrap.dedent(f"""\
        #!/bin/bash
        [ "$1" = compose ] || exit 1
        shift 3                                  # compose -f FILE
        [ "$1" = exec ] || exit 1; shift
        while [ "${{1#-}}" != "$1" ]; do shift; done   # -T, -d
        shift                                    # service
        cd "{box}"
        if [ "{mode}" = nostdin ]; then exec "$@" </dev/null; fi
        exec "$@"
        """))
    fake.chmod(0o755)
    return fake


def test_om_put_copies_and_verifies(tmp_path):
    fake = _fake_ctr(tmp_path, "ok")
    src = tmp_path / "secret.yaml"; src.write_text("apiKey: x\n" * 50)
    body = _om_helpers() + f'\nCTR="{fake}"; COMPOSE_FILE=x; ING_SVC=om-ingestion\nput "{src}" ./copied.yaml && echo PUT-OK\n'
    r = subprocess.run(["bash", "-c", "set -euo pipefail\n" + body], text=True, capture_output=True, timeout=30)
    assert "PUT-OK" in r.stdout, r.stderr
    assert (tmp_path / "container" / "copied.yaml").read_text() == src.read_text()


def test_om_put_detects_dropped_stdin(tmp_path):
    fake = _fake_ctr(tmp_path, "nostdin")
    src = tmp_path / "secret.yaml"; src.write_text("x" * 100)
    body = _om_helpers() + f'\nCTR="{fake}"; COMPOSE_FILE=x; ING_SVC=om-ingestion\nput "{src}" ./copied.yaml || echo PUT-FAILED\n'
    r = subprocess.run(["bash", "-c", "set -euo pipefail\n" + body], text=True, capture_output=True, timeout=30)
    assert "PUT-FAILED" in r.stdout and "did not pass stdin through" in r.stderr


def test_om_dc_exec_never_reads_callers_stdin(tmp_path):
    fake = _fake_ctr(tmp_path, "ok")
    body = _om_helpers() + f'\nCTR="{fake}"; COMPOSE_FILE=x; ING_SVC=om-ingestion\n' \
        'dc_exec "$ING_SVC" sh -c "cat >/dev/null"; read -r line; echo "still-mine=$line"\n'
    r = subprocess.run(["bash", "-c", "set -euo pipefail\n" + body], text=True, capture_output=True,
                       input="caller-line\n", timeout=30)
    assert "still-mine=caller-line" in r.stdout, r.stderr


# --------------------------------------------------------------------------- docker up: Metabase password
@bash_params
@pytest.mark.parametrize("inspect_rc,inspect_out,expect_new", [
    (1, "Error: No such volume: ibmas-lakehouse-demo_metabase-db-data", True),
    (0, "[{}]", False),                                         # existing Metabase keeps its password
    (1, "Cannot connect to the Docker daemon", False),          # unanswered is not "absent"
])
def test_docker_mb_password_only_for_a_new_stack(bash, tmp_path, inspect_rc, inspect_out, expect_new):
    root = _root(tmp_path)
    envf = root / ".env"
    envf.write_text("WXD_SCHEMA=dbt_lh\n"); envf.chmod(0o600)
    fake = tmp_path / "fakedocker"
    fake.write_text(f'#!/bin/sh\n[ "$1 $2" = "volume inspect" ] && {{ echo "{inspect_out}"; exit {inspect_rc}; }}\nexit 0\n')
    fake.chmod(0o755)
    r = run_bash(bash, root, f'CTR_BIN="{fake}"; _docker_mb_password; echo "exported=${{MB_SETUP_PASSWORD:+yes}}"')
    assert r.returncode == 0, r.stderr
    text = envf.read_text()
    if expect_new:
        pw = text.split("MB_SETUP_PASSWORD=", 1)[1].strip()
        assert len(pw) >= 16 and pw != "admin12345"
        assert pw not in r.stdout + r.stderr                 # never printed
        assert "exported=yes" in r.stdout
        assert list(root.glob(".env.backup.[0-9]*"))         # backed up first
        assert stat.S_IMODE(envf.stat().st_mode) == 0o600
    else:
        assert "MB_SETUP_PASSWORD" not in text and "exported=yes" not in r.stdout


# --------------------------------------------------------------------------- run-all: one engine per run
@bash_params
@pytest.mark.parametrize("opts,refused", [
    ("--with spark,kafka", True),
    ("--only dbt,spark", True),
    ("--only dbt,spark,kafka", True),
    ("--only setup,upload,dbt", False),
    ("--with kafka --skip dbt", False),
    ("--only governance,catalog", False),
])
def test_run_all_never_runs_two_engines(bash, tmp_path, opts, refused):
    root = _ra_root(tmp_path)
    r = run_bash(bash, root, RUNALL_STUBS + f"cmd_run_all {opts} --plan --skip-preflight --no-preflight")
    if refused:
        assert r.returncode != 0 and "more than one engine" in r.stderr, r.stderr[-800:]
    else:
        assert "more than one engine" not in r.stderr, r.stderr[-800:]


def test_menu_entries_are_grouped_and_numbered_without_the_headers():
    import re
    src = (CLI / "menu.sh").read_text()
    entries = re.findall(r'^\s+"([^"]*)"$', src.split("local -a ENTRIES=(", 1)[1].split("\n  )", 1)[0], re.M)
    headers = [e for e in entries if e.startswith("§")]
    items = [e for e in entries if not e.startswith("§")]
    assert [h.lstrip("§").split("(")[0].strip() for h in headers][:3] == \
        ["CHECK AND PREPARE", "RUN ONE USE CASE", "SINGLE STEPS"]
    assert any(h.startswith("§OPTIONAL - GOVERNANCE") for h in headers)
    assert any(h.startswith("§OPTIONAL - LOCAL SERVICES") for h in headers)
    cmds = [e.split("|", 1)[0] for e in items]
    for c in ("run-all dbt", "run-all spark", "run-all kafka", "spark relay", "kafka lineage --emit"):
        assert c in cmds, c
    assert "run-all" not in cmds                      # the bare, all-in-one entry is gone
    assert cmds.index("preflight") < cmds.index("run-all dbt")      # prepare comes first
