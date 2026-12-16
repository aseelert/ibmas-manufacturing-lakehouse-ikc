#!/usr/bin/env python3
import argparse
import json
import os
import pathlib
import re
import select
import ssl
import subprocess
import sys
import time
import tomllib
import urllib.error
import urllib.request


ROOT = pathlib.Path(__file__).resolve().parents[2]


def load_env():
    values = {}
    env_file = ROOT / ".env"
    if not env_file.exists():
        return values

    for raw_line in env_file.read_text(errors="replace").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip()
        if value.startswith(("\"", "'")):
            value = value.strip("\"'")
        else:
            value = re.split(r"\s+#", value, maxsplit=1)[0].strip()
        values[key.strip()] = value
    return values


def send_json_line(proc, payload):
    proc.stdin.write((json.dumps(payload) + "\n").encode())
    proc.stdin.flush()


def read_json_line(proc, timeout=75):
    fd = proc.stdout.fileno()
    end = time.time() + timeout
    line = b""

    while not line.endswith(b"\n"):
        if proc.poll() is not None:
            raise EOFError("process exited before response")
        if time.time() > end:
            raise TimeoutError("response timeout")
        ready, _, _ = select.select([fd], [], [], 0.25)
        if ready:
            chunk = os.read(fd, 1)
            if not chunk:
                raise EOFError("stdout closed")
            line += chunk

    return json.loads(line)


def initialize_payload(client_name):
    return {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": client_name, "version": "1.0"},
        },
    }


def tools_payload(request_id=2):
    return {"jsonrpc": "2.0", "id": request_id, "method": "tools/list", "params": {}}


def test_stdio_server(server_name):
    success = False
    proc = subprocess.Popen(
        ["/bin/zsh", "scripts/codex-mcp/launch-ibm-mcp", server_name],
        cwd=ROOT,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        send_json_line(proc, initialize_payload("codex-stdio-test"))
        init = read_json_line(proc)
        send_json_line(proc, {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}})
        send_json_line(proc, tools_payload())
        tools = read_json_line(proc)
        names = [tool.get("name") for tool in tools.get("result", {}).get("tools", [])]
        caps = sorted(init.get("result", {}).get("capabilities", {}).keys())
        success = True
        return True, {"capabilities": caps, "tool_count": len(names), "tool_names": names[:30]}
    except Exception as exc:
        return False, {"error": f"{type(exc).__name__}: {exc}"}
    finally:
        proc.terminate()
        try:
            _, stderr = proc.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            _, stderr = proc.communicate()
        if stderr and not success:
            sys.stderr.write(stderr.decode(errors="replace")[:3000])


def parse_sse_or_json(payload):
    text = payload.decode(errors="replace")
    stripped = text.strip()
    if stripped.startswith("{"):
        return json.loads(stripped)

    data_lines = []
    for line in text.splitlines():
        if line.startswith("data:"):
            data_lines.append(line.split(":", 1)[1].strip())
    if data_lines:
        return json.loads("\n".join(data_lines))
    return {"raw": stripped[:1000]}


def post_http_mcp(url, api_key, ca_bundle, payload, session_id=None):
    headers = {
        "Authorization": "ApiKey " + api_key,
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    if session_id:
        headers["Mcp-Session-Id"] = session_id

    context = ssl.create_default_context(cafile=ca_bundle if ca_bundle and pathlib.Path(ca_bundle).exists() else None)
    request = urllib.request.Request(url, data=json.dumps(payload).encode(), method="POST", headers=headers)
    with urllib.request.urlopen(request, context=context, timeout=30) as response:
        return response.status, response.headers, parse_sse_or_json(response.read(20000))


def test_http_server():
    env = load_env()
    api_key = env.get("WXD_API_KEY") or env.get("DI_APIKEY")
    if not api_key:
        return False, {"error": "missing WXD_API_KEY or DI_APIKEY in .env"}

    url = "https://cpd-cpd-instance.apps.cluster.example.com/data_intg_ai/v1/mcp"
    ca_bundle = env.get("WXD_SSL_VERIFY") or str(ROOT / "certs" / "watsonxdata-ca.pem")

    try:
        status, headers, init = post_http_mcp(url, api_key, ca_bundle, initialize_payload("codex-http-test"))
        session_id = headers.get("Mcp-Session-Id")
        result = {
            "initialize_status": status,
            "session": "present" if session_id else "absent",
            "capabilities": sorted(init.get("result", {}).get("capabilities", {}).keys()),
        }
        if session_id:
            try:
                _, _, tools = post_http_mcp(url, api_key, ca_bundle, tools_payload(), session_id=session_id)
                names = [tool.get("name") for tool in tools.get("result", {}).get("tools", [])]
                result["tool_count"] = len(names)
                result["tool_names"] = names[:30]
            except Exception as exc:
                result["tools_error"] = f"{type(exc).__name__}: {exc}"
        return True, result
    except urllib.error.HTTPError as exc:
        body = exc.read(1000).decode(errors="replace").replace(api_key, "***")
        return False, {"error": f"HTTP {exc.code}: {body}"}
    except Exception as exc:
        return False, {"error": f"{type(exc).__name__}: {exc}"}


def test_validator_server():
    proc = subprocess.Popen(
        ["python3", "scripts/mcp/watsonxdata-validator-mcp.py"],
        cwd=ROOT,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        send_json_line(proc, initialize_payload("codex-validator-test"))
        read_json_line(proc)
        send_json_line(proc, {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}})
        send_json_line(proc, tools_payload())
        tools = read_json_line(proc)
        names = [tool.get("name") for tool in tools.get("result", {}).get("tools", [])]
        send_json_line(
            proc,
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "validate_lakehouse", "arguments": {}},
            },
        )
        validation = read_json_line(proc)
        is_error = validation.get("result", {}).get("isError", False)
        if is_error:
            text = validation.get("result", {}).get("content", [{}])[0].get("text", "")
            return False, {"tool_count": len(names), "tool_names": names, "error": text}
        return True, {"tool_count": len(names), "tool_names": names, "validation": "ok"}
    except Exception as exc:
        return False, {"error": f"{type(exc).__name__}: {exc}"}
    finally:
        proc.terminate()
        try:
            _, stderr = proc.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            _, stderr = proc.communicate()
        if stderr:
            sys.stderr.write(stderr.decode(errors="replace")[:3000])


def main():
    parser = argparse.ArgumentParser(description="Test this repo's Codex MCP setup.")
    parser.add_argument(
        "--include-disabled",
        action="store_true",
        help="Also test MCP servers marked enabled = false in .codex/config.toml.",
    )
    args = parser.parse_args()

    config = tomllib.loads((ROOT / ".codex" / "config.toml").read_text())
    enabled = {
        name: server.get("enabled", True)
        for name, server in config.get("mcp_servers", {}).items()
    }

    tests = {
        "watsonxdata-documents": lambda: test_stdio_server("watsonxdata-documents"),
        "watsonxdata-lakehouse-validator": test_validator_server,
        "ibm-watsonx-data-intelligence": lambda: test_stdio_server("ibm-watsonx-data-intelligence"),
        "ibm-agentic-data-integration": lambda: test_stdio_server("ibm-agentic-data-integration"),
        "ibm-agentic-data-integration-mcp-remote": test_http_server,
    }

    failed = False
    for name, test in tests.items():
        if not enabled.get(name, True) and not args.include_disabled:
            print(json.dumps({"name": name, "ok": True, "skipped": "disabled in .codex/config.toml"}, indent=2))
            continue
        ok, details = test()
        print(json.dumps({"name": name, "ok": ok, **details}, indent=2))
        failed = failed or not ok

    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
