#!/usr/bin/env python3
"""Smoke test for google-aistudio-tts-mcp (use --live after filling api_key)."""

import json, subprocess, sys
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
live = "--live" in sys.argv
reqs = [
    {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "smoke", "version": "1.0"}}},
    {"jsonrpc": "2.0", "method": "notifications/initialized"},
    {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
    {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "tts_status", "arguments": {}}},
]
if live:
    reqs.append({"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "tts_list_models", "arguments": {}}})
    reqs.append({"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "tts_generate_speech", "arguments": {"text": "测试成功，Google AI Studio 语音合成已就绪。", "voice": "Kore"}}})

proc = subprocess.Popen([sys.executable, str(BASE_DIR / "server.py")], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8")
for r in reqs:
    proc.stdin.write(json.dumps(r, ensure_ascii=False) + "\n")
proc.stdin.close()
out, err = proc.stdout.read(), proc.stderr.read()
proc.wait(timeout=60)
for line in out.splitlines():
    obj = json.loads(line)
    if obj.get("id") == 2 and "result" in obj:
        print(json.dumps({"id": 2, "tools": [t["name"] for t in obj["result"]["tools"]]}, ensure_ascii=False))
    else:
        print(line[:1200])
if err.strip():
    print("STDERR:", err.strip(), file=sys.stderr)