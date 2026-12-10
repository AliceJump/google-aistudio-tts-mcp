#!/usr/bin/env python3
"""Lightweight CLI helper for interacting with tts_queue_daemon.py."""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

MCP_DIR = Path(__file__).resolve().parent
if str(MCP_DIR) not in sys.path:
    sys.path.insert(0, str(MCP_DIR))

from tts_queue_daemon import (  # noqa: E402
    DEFAULT_QUEUE_ROOT,
    TTSQueueDaemon,
    atomic_write_json,
    safe_job_id,
)


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if sys.platform == "win32":
        import ctypes

        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        k32 = ctypes.windll.kernel32
        handle = k32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
        if not handle:
            return False
        try:
            code = ctypes.c_ulong(0)
            if k32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return code.value == STILL_ACTIVE
            return True
        finally:
            k32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def _cmd_start(args: argparse.Namespace) -> int:
    q = Path(args.queue_dir)
    pid_file = q / "runtime" / "daemon.pid"
    if pid_file.is_file():
        try:
            rec = json.loads(pid_file.read_text(encoding="utf-8"))
            old_pid = int(rec.get("pid") or 0)
            if _pid_alive(old_pid):
                print(json.dumps({"ok": True, "already_running": True, "pid": old_pid, "queue_dir": str(q)}, ensure_ascii=False, indent=2))
                return 0
        except Exception:
            pass

    daemon_script = MCP_DIR / "tts_queue_daemon.py"
    cmd = [sys.executable, str(daemon_script), "--watch", "--queue-dir", str(q), "--poll-ms", str(int(args.poll_ms))]
    popen_kwargs: dict[str, Any] = {
        "cwd": str(MCP_DIR),
        "stdin": subprocess.DEVNULL,
        "stdout": subprocess.DEVNULL,
        "stderr": subprocess.DEVNULL,
        "close_fds": True,
    }
    if sys.platform == "win32":
        flags = (
            getattr(subprocess, "DETACHED_PROCESS", 0x00000008)
            | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)
            | getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)
        )
        popen_kwargs["creationflags"] = flags
    proc = subprocess.Popen(cmd, **popen_kwargs)

    # Wait up to 4s for pid file & status.json to appear (note: uv venv python.exe shim may spawn a child PID)
    launch_wall = time.time() - 1.0
    deadline = time.monotonic() + 4.0
    while time.monotonic() < deadline:
        if pid_file.is_file() and pid_file.stat().st_mtime >= launch_wall:
            try:
                rec = json.loads(pid_file.read_text(encoding="utf-8"))
                real_pid = int(rec.get("pid") or 0)
                if real_pid > 0 and _pid_alive(real_pid):
                    print(json.dumps({"ok": True, "started": True, "pid": real_pid, "queue_dir": str(q)}, ensure_ascii=False, indent=2))
                    return 0
            except Exception:
                pass
        time.sleep(0.1)

    alive = _pid_alive(proc.pid)
    print(json.dumps({"ok": alive, "started": alive, "pid": proc.pid, "queue_dir": str(q), "note": "pid_file_pending"}, ensure_ascii=False, indent=2))
    return 0 if alive else 1


def _cmd_stop(args: argparse.Namespace) -> int:
    q = Path(args.queue_dir)
    pid_file = q / "runtime" / "daemon.pid"
    if not pid_file.is_file():
        print(json.dumps({"ok": True, "stopped": False, "note": "not_running"}, ensure_ascii=False, indent=2))
        return 0
    rec = json.loads(pid_file.read_text(encoding="utf-8"))
    pid = int(rec.get("pid") or 0)
    if not _pid_alive(pid):
        pid_file.unlink(missing_ok=True)
        print(json.dumps({"ok": True, "stopped": False, "stale_pid_cleaned": pid}, ensure_ascii=False, indent=2))
        return 0

    if sys.platform == "win32":
        subprocess.run(
            ["taskkill", "/PID", str(pid), "/T", "/F"],
            capture_output=True,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000),
            timeout=10,
        )
    else:
        os.kill(pid, signal.SIGTERM)
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline and _pid_alive(pid):
        time.sleep(0.1)
    pid_file.unlink(missing_ok=True)
    print(json.dumps({"ok": not _pid_alive(pid), "stopped": True, "pid": pid}, ensure_ascii=False, indent=2))
    return 0


def _cmd_status(args: argparse.Namespace) -> int:
    q = Path(args.queue_dir)
    status_file = q / "runtime" / "status.json"
    pid_file = q / "runtime" / "daemon.pid"
    pid_rec = json.loads(pid_file.read_text(encoding="utf-8")) if pid_file.is_file() else None
    alive = _pid_alive(int(pid_rec.get("pid") or 0)) if isinstance(pid_rec, dict) else False
    out: dict[str, Any] = {
        "queue_dir": str(q),
        "running": alive,
        "daemon_status": json.loads(status_file.read_text(encoding="utf-8")) if status_file.is_file() else None,
        "pid_record": pid_rec,
    }
    if args.with_api_status:
        import server as tts_srv  # noqa: PLC0415

        out["api_status"] = tts_srv._tool_status()
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def _cmd_list(args: argparse.Namespace) -> int:
    q = Path(args.queue_dir)
    out: dict[str, Any] = {}
    for bucket in ("pending", "processing", "ready_for_qc", "done", "failed"):
        d = q / bucket
        if not d.exists():
            out[bucket] = []
            continue
        items = [
            p.stem
            for p in sorted(d.glob("*.json"), key=lambda x: x.stat().st_mtime, reverse=True)
            if not p.name.endswith((".result.json", ".error.json")) and not p.name.startswith(".")
        ]
        out[bucket] = items[: int(args.limit)]
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def _cmd_inspect(args: argparse.Namespace) -> int:
    q = Path(args.queue_dir)
    jid = safe_job_id(args.job_id)
    for bucket, suffix in (
        ("ready_for_qc", ".result.json"),
        ("done", ".result.json"),
        ("failed", ".error.json"),
        ("processing", ".json"),
        ("pending", ".json"),
    ):
        cand = q / bucket / f"{jid}{suffix}"
        if cand.is_file():
            data = json.loads(cand.read_text(encoding="utf-8-sig"))
            print(json.dumps({"bucket": bucket, "file": str(cand), "data": data}, ensure_ascii=False, indent=2))
            return 0
    print(json.dumps({"ok": False, "error": f"Job '{jid}' not found in {q}"}, ensure_ascii=False, indent=2))
    return 1


def _cmd_validate(args: argparse.Namespace) -> int:
    src = Path(args.file)
    job = json.loads(src.read_text(encoding="utf-8-sig"))
    daemon = TTSQueueDaemon(queue_root=Path(args.queue_dir))
    errors, warnings = daemon.validate_job_schema(job)
    out = {"ok": len(errors) == 0, "errors": errors, "warnings": warnings}
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if out["ok"] else 1


def _cmd_submit(args: argparse.Namespace) -> int:
    src = Path(args.file)
    job = json.loads(src.read_text(encoding="utf-8-sig"))
    q = Path(args.queue_dir)
    daemon = TTSQueueDaemon(queue_root=q)
    daemon.ensure_dirs()
    errors, warnings = daemon.validate_job_schema(job)
    if errors:
        print(json.dumps({"ok": False, "errors": errors, "warnings": warnings}, ensure_ascii=False, indent=2))
        return 1
    jid = safe_job_id(str(job.get("job_id") or src.stem))
    job["job_id"] = jid
    action = str(job.get("action") or "synthesize").strip().lower()
    if action in ("retry", "approve"):
        dest = q / "pending" / f"{action}_{jid}_{int(time.time() * 1000)}.json"
    else:
        dest = q / "pending" / f"{jid}.json"
    min_mtime = time.time() - 0.05
    atomic_write_json(dest, job)
    result: dict[str, Any] = {"ok": True, "job_id": jid, "submitted_to": str(dest), "warnings": warnings}
    if args.wait > 0:
        result["waited"] = _wait_for_job(
            q,
            jid,
            float(args.wait),
            expect_done=(action == "approve"),
            min_mtime=min_mtime,
            submitted_file=dest,
        )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


def _cmd_approve(args: argparse.Namespace) -> int:
    q = Path(args.queue_dir)
    jid = safe_job_id(args.job_id)
    payload: dict[str, Any] = {"action": "approve", "job_id": jid}
    dispatch_override: dict[str, Any] = {}
    if args.send_as:
        dispatch_override["send_as"] = args.send_as
    if args.translation:
        dispatch_override["translation"] = args.translation
    if dispatch_override:
        payload["dispatch"] = dispatch_override
    dest = q / "pending" / f"approve_{jid}_{int(time.time() * 1000)}.json"
    min_mtime = time.time() - 0.05
    atomic_write_json(dest, payload)
    out: dict[str, Any] = {"ok": True, "job_id": jid, "submitted_to": str(dest)}
    if args.wait > 0:
        out["waited"] = _wait_for_job(
            q,
            jid,
            float(args.wait),
            expect_done=True,
            min_mtime=min_mtime,
            submitted_file=dest,
        )
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def _cmd_retry(args: argparse.Namespace) -> int:
    q = Path(args.queue_dir)
    jid = safe_job_id(args.job_id)
    segs = [int(x.strip()) for x in str(args.segments or "").split(",") if x.strip()]
    payload: dict[str, Any] = {"action": "retry", "job_id": jid, "retry_segments": segs}
    if args.qc_mode:
        payload["qc_mode"] = args.qc_mode
    dest = q / "pending" / f"retry_{jid}_{int(time.time() * 1000)}.json"
    min_mtime = time.time() - 0.05
    atomic_write_json(dest, payload)
    out: dict[str, Any] = {"ok": True, "job_id": jid, "retry_segments": segs, "submitted_to": str(dest)}
    if args.wait > 0:
        out["waited"] = _wait_for_job(
            q,
            jid,
            float(args.wait),
            min_mtime=min_mtime,
            submitted_file=dest,
        )
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


def _wait_for_job(
    q: Path,
    jid: str,
    timeout_sec: float,
    *,
    expect_done: bool = False,
    min_mtime: float = 0.0,
    submitted_file: Path | None = None,
) -> dict[str, Any]:
    start = time.monotonic()
    submitted_name = submitted_file.name if submitted_file is not None else None
    submitted_stem = submitted_file.stem if submitted_file is not None else None

    def _fresh(p: Path) -> bool:
        try:
            return p.is_file() and p.stat().st_mtime >= min_mtime
        except OSError:
            return False

    while time.monotonic() - start < timeout_sec:
        # Wait until submitted file is claimed & finished (prevents returning stale previous result.json!)
        if submitted_name:
            if (q / "pending" / submitted_name).exists() or (q / "processing" / submitted_name).exists():
                time.sleep(0.15)
                continue

        if submitted_stem:
            action_err = q / "failed" / f"{submitted_stem}.action.error.json"
            if _fresh(action_err):
                return {"bucket": "failed", "error": json.loads(action_err.read_text(encoding="utf-8-sig"))}

        done_res = q / "done" / f"{jid}.result.json"
        if _fresh(done_res):
            return {"bucket": "done", "result": json.loads(done_res.read_text(encoding="utf-8-sig"))}
        if not expect_done:
            qc_res = q / "ready_for_qc" / f"{jid}.result.json"
            if _fresh(qc_res):
                return {"bucket": "ready_for_qc", "result": json.loads(qc_res.read_text(encoding="utf-8-sig"))}
        err_res = q / "failed" / f"{jid}.error.json"
        if _fresh(err_res):
            return {"bucket": "failed", "error": json.loads(err_res.read_text(encoding="utf-8-sig"))}
        time.sleep(0.2)
    return {"bucket": "timeout", "elapsed_sec": round(time.monotonic() - start, 2)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Control CLI for Google AI Studio TTS Queue Daemon")
    parser.add_argument("--queue-dir", default=str(DEFAULT_QUEUE_ROOT))
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_start = sub.add_parser("start", help="Start detached background TTS queue daemon")
    p_start.add_argument("--poll-ms", type=int, default=300)
    p_start.set_defaults(func=_cmd_start)

    p_stop = sub.add_parser("stop", help="Stop running TTS queue daemon")
    p_stop.set_defaults(func=_cmd_stop)

    p_st = sub.add_parser("status", help="Show daemon status & optional API balances")
    p_st.add_argument("--with-api-status", action="store_true")
    p_st.set_defaults(func=_cmd_status)

    p_ls = sub.add_parser("list", help="List jobs in each queue state")
    p_ls.add_argument("--limit", type=int, default=15)
    p_ls.set_defaults(func=_cmd_list)

    p_in = sub.add_parser("inspect", help="Inspect result/error JSON of a job")
    p_in.add_argument("job_id")
    p_in.set_defaults(func=_cmd_inspect)

    p_val = sub.add_parser("validate", help="Offline validate a job JSON file")
    p_val.add_argument("file")
    p_val.set_defaults(func=_cmd_validate)

    p_sub = sub.add_parser("submit", help="Validate & atomically submit a job JSON")
    p_sub.add_argument("file")
    p_sub.add_argument("--wait", type=float, default=0.0, help="Optional seconds to wait for completion")
    p_sub.set_defaults(func=_cmd_submit)

    p_app = sub.add_parser("approve", help="Approve a ready_for_qc job for dispatch")
    p_app.add_argument("job_id")
    p_app.add_argument("--send-as", choices=["voice", "upload_file", "both"])
    p_app.add_argument("--translation")
    p_app.add_argument("--wait", type=float, default=0.0)
    p_app.set_defaults(func=_cmd_approve)

    p_ret = sub.add_parser("retry", help="Retry specific 1-based segments of an existing job")
    p_ret.add_argument("job_id")
    p_ret.add_argument("--segments", required=True, help="Comma-separated 1-based segment indices, e.g. 3,4,6")
    p_ret.add_argument("--qc-mode", choices=["auto_send", "stage_for_qc", "synthesize_only"])
    p_ret.add_argument("--wait", type=float, default=0.0)
    p_ret.set_defaults(func=_cmd_retry)

    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
