#!/usr/bin/env python3
"""Declarative JSON-driven background polling daemon for Google AI Studio Gemini TTS.

Features:
- Watches `tts_queue/pending/*.json` with single-instance Windows named mutex & crash recovery.
- Directly imports sibling `server.py` (100% reuses config.json, proxy, multi-key ledger & budget guard).
- Modes: `single`, `concat` (multi-character/multi-segment), `batch` (multi-clip + summary), `dialogue`.
- Actions: `synthesize` (default), `approve` (release `ready_for_qc`), `retry` (partial segment retake),
  `status`, `usage`, `list_voices`.
- Segment-level SHA-256 content-hash cache (`work/<job_id>/`) for zero-waste partial retakes & DSP tweaks.
- Rich FFmpeg DSP pipeline: safe_asmr/peak/loudnorm/fixed normalization, per-segment gain_db, stereo/binaural
  pan (`-1.0..1.0`, `left`/`right`/`sweep_lr`/`sweep_rl`), speed, fade in/out, silence trim, crossfade,
  ASMR dry/warm vocal chain, BGM mixing, Foley SFX presets & custom tracks with sidechain ducking.
- Guardrails: mandatory English `style` check, closing-tag sanitizer (`</singing>`), 3.8 `text_normalization`
  guard, configurable Japanese kanji-to-kana pronunciation fixes, paired-voice 429 failover.
- Optional local file-queue dispatch integration: `dispatch_ctl.cjs validate` pre-check, `main`/`group_bot` queue isolation,
  `send_as: voice|upload_file`, atomic enqueue, and `sent.log` receipt barrier to prevent translation
  overtaking long SILK voice transcodes.
"""

from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import math
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

MCP_DIR = Path(__file__).resolve().parent
if str(MCP_DIR) not in sys.path:
    sys.path.insert(0, str(MCP_DIR))

# Built-in ASMR Foley presets (can be extended via config.json -> queue_daemon.sfx_presets)
SFX_PRESETS: dict[str, dict[str, Any]] = {
    "earphone_wet": {
        "label": "Freesound wet mouth + close breathing",
        "tracks": [
            {"file": "freesound/mouth_wet_2.mp3", "gain": 0.55, "tempo": 1.0, "pan": "c0=0.85*c0|c1=0.65*c1"},
            {"file": "freesound/mouth_wet_1.mp3", "gain": 0.35, "tempo": 0.96, "pan": "c0=0.65*c0|c1=0.90*c1"},
            {"file": "real/breathing_0.mp3", "gain": 0.16, "tempo": 1.15, "pan": None},
        ],
    },
    "collar_bell_ride": {
        "label": "Freesound wet + bell + breathing",
        "tracks": [
            {"file": "freesound/mouth_wet_2.mp3", "gain": 0.52, "tempo": 1.04, "pan": "c0=0.80*c0|c1=0.70*c1"},
            {"file": "real/bell_933.mp3", "gain": 0.16, "tempo": 1.0, "pan": "c0=0.60*c0|c1=1.0*c1"},
            {"file": "real/breathing_0.mp3", "gain": 0.14, "tempo": 1.18, "pan": None},
        ],
    },
    "bathroom_shower": {
        "label": "Bathroom shower ambient + wet",
        "tracks": [
            {"file": "bathroom_shower.wav", "gain": 0.20, "tempo": 1.0, "pan": None},
            {"file": "freesound/mouth_wet_1.mp3", "gain": 0.48, "tempo": 1.0, "pan": None},
            {"file": "real/breathing_0.mp3", "gain": 0.14, "tempo": 1.12, "pan": None},
        ],
    },
    "midnight_whisper": {
        "label": "Midnight whisper wet + soft breathing",
        "tracks": [
            {"file": "freesound/mouth_wet_1.mp3", "gain": 0.52, "tempo": 0.95, "pan": "c0=0.90*c0|c1=0.65*c1"},
            {"file": "real/breathing_0.mp3", "gain": 0.20, "tempo": 1.10, "pan": "c0=0.70*c0|c1=0.95*c1"},
        ],
    },
}

DEFAULT_KANJI_SAFE_FIXES: dict[str, str] = {}

HIGH_RISK_JA_KANJI_HINTS: dict[str, str] = {
    "絞って": "しぼって",
    "顎の下": "あごのした",
    "耳元": "みみもと",
    "限界": "げんかい",
    "全部": "ぜんぶ",
    "奥まで": "おくまで",
    "我慢": "がまん",
    "一歩": "いっぽ",
    "吐息": "といき",
    "囁き": "ささやき",
}


def _resolve_config_path(config_path: Path | None = None) -> Path:
    if config_path is not None:
        return Path(config_path)
    env_p = os.environ.get("AISTUDIO_TTS_CONFIG", "").strip()
    if env_p:
        return Path(env_p)
    return MCP_DIR / "config.json"


def _resolve_cfg_path_val(raw: Any, fallback: Path) -> Path:
    s = str(raw or "").strip()
    if not s:
        return fallback
    p = Path(os.path.expandvars(os.path.expanduser(s)))
    if not p.is_absolute():
        p = (MCP_DIR / p).resolve()
    return p


def load_daemon_settings(config_path: Path | None = None) -> dict[str, Any]:
    cfg_file = _resolve_config_path(config_path)
    cfg: dict[str, Any] = {}
    if cfg_file.is_file():
        try:
            loaded = json.loads(cfg_file.read_text(encoding="utf-8-sig"))
            if isinstance(loaded, dict):
                cfg = loaded
        except Exception:
            cfg = {}
    qd = cfg.get("queue_daemon") if isinstance(cfg.get("queue_daemon"), dict) else {}

    def _pick_path(env_key: str, qd_key: str, fallback: Path) -> Path:
        env_val = os.environ.get(env_key, "").strip()
        if env_val:
            return _resolve_cfg_path_val(env_val, fallback)
        return _resolve_cfg_path_val(qd.get(qd_key), fallback)

    top_out = _resolve_cfg_path_val(cfg.get("output_dir"), MCP_DIR / "outputs")
    queue_root = _pick_path("TTS_QUEUE_DIR", "queue_dir", MCP_DIR / "tts_queue")
    output_root = _pick_path("TTS_OUTPUT_DIR", "output_dir", top_out)
    dispatch_main_dir = _pick_path("QQ_DISPATCH_QUEUE_DIR", "dispatch_main_dir", MCP_DIR / "dispatch_queue")
    dispatch_group_bot_dir = _pick_path(
        "QQ_DISPATCH_GROUP_BOT_DIR", "dispatch_group_bot_dir", MCP_DIR / "dispatch_queue_group_bot"
    )
    qq_runtime_dir = _pick_path("QQ_ANTIGRAVITY_RUNTIME_DIR", "qq_runtime_dir", MCP_DIR / "dispatch_runtime")
    dispatch_ctl_path = _pick_path("QQ_DISPATCH_CTL", "dispatch_ctl_path", MCP_DIR / "tools" / "dispatch_ctl.cjs")
    wake_notify_script = _pick_path(
        "QQ_WAKE_NOTIFY_SCRIPT",
        "wake_notify_script",
        dispatch_ctl_path.parent / "wake_session_notify.cjs",
    )
    node_exe = _pick_path("QQ_NODE24_EXE", "node_exe", MCP_DIR / "runtime" / "node.exe")
    sfx_dir = _pick_path("QQ_SFX_DIR", "sfx_dir", MCP_DIR / "sfx_lib")
    default_notify = dict(qd.get("notify")) if isinstance(qd.get("notify"), dict) else {}

    raw_ffmpeg = os.environ.get("FFMPEG_PATH", "").strip() or str(qd.get("ffmpeg_path") or "").strip()
    raw_ffprobe = os.environ.get("FFPROBE_PATH", "").strip() or str(qd.get("ffprobe_path") or "").strip()
    ffmpeg_path = _resolve_cfg_path_val(raw_ffmpeg, Path("")) if raw_ffmpeg else None
    ffprobe_path = _resolve_cfg_path_val(raw_ffprobe, Path("")) if raw_ffprobe else None

    default_voice = str(qd.get("default_voice") or cfg.get("default_voice") or "Leda").strip() or "Leda"
    default_key_name = str(qd.get("default_key_name") or cfg.get("active_key") or "key1").strip() or None

    raw_aliases = qd.get("voice_aliases") if isinstance(qd.get("voice_aliases"), dict) else {}
    voice_aliases: dict[str, dict[str, str]] = {}
    for k, v in raw_aliases.items():
        if isinstance(v, dict) and str(v.get("voice") or "").strip():
            alias_k = str(k).strip().lower()
            if alias_k:
                voice_aliases[alias_k] = {
                    "key_name": str(v.get("key_name") or default_key_name or "key1").strip(),
                    "voice": str(v["voice"]).strip(),
                    "label": str(v.get("label") or v["voice"]).strip(),
                }

    failover_pairs: dict[tuple[str, str], tuple[str, str]] = {}
    raw_pairs = qd.get("custom_voice_failover_pairs")
    if isinstance(raw_pairs, list):
        for item in raw_pairs:
            if isinstance(item, dict):
                fk = str(item.get("from_key") or "").strip()
                fv = str(item.get("from_voice") or "").strip()
                tk = str(item.get("to_key") or "").strip()
                tv = str(item.get("to_voice") or "").strip()
                if fk and fv and tk and tv:
                    failover_pairs[(fk, fv)] = (tk, tv)
    elif isinstance(raw_pairs, dict):
        for k, v in raw_pairs.items():
            if ":" in str(k) and isinstance(v, (list, tuple)) and len(v) == 2:
                fk, fv = str(k).split(":", 1)
                failover_pairs[(fk.strip(), fv.strip())] = (str(v[0]).strip(), str(v[1]).strip())

    kanji_safe_fixes: dict[str, str] = dict(DEFAULT_KANJI_SAFE_FIXES)
    if isinstance(qd.get("kanji_safe_fixes"), dict):
        for k, v in qd["kanji_safe_fixes"].items():
            if str(k).strip() and str(v).strip():
                kanji_safe_fixes[str(k)] = str(v)

    kanji_high_risk_hints: dict[str, str] = dict(HIGH_RISK_JA_KANJI_HINTS)
    if isinstance(qd.get("kanji_high_risk_hints"), dict):
        for k, v in qd["kanji_high_risk_hints"].items():
            if str(k).strip() and str(v).strip():
                kanji_high_risk_hints[str(k)] = str(v)

    sfx_presets: dict[str, dict[str, Any]] = dict(SFX_PRESETS)
    if isinstance(qd.get("sfx_presets"), dict):
        for k, v in qd["sfx_presets"].items():
            if isinstance(v, dict) and isinstance(v.get("tracks"), list):
                sfx_presets[str(k).strip().lower()] = v

    return {
        "queue_root": queue_root,
        "output_root": output_root,
        "dispatch_main_dir": dispatch_main_dir,
        "dispatch_group_bot_dir": dispatch_group_bot_dir,
        "qq_runtime_dir": qq_runtime_dir,
        "dispatch_ctl_path": dispatch_ctl_path,
        "wake_notify_script": wake_notify_script,
        "default_notify": default_notify,
        "node_exe": node_exe,
        "sfx_dir": sfx_dir,
        "ffmpeg_path": ffmpeg_path,
        "ffprobe_path": ffprobe_path,
        "default_voice": default_voice,
        "default_key_name": default_key_name,
        "voice_aliases": voice_aliases,
        "custom_voice_failover_pairs": failover_pairs,
        "kanji_safe_fixes": kanji_safe_fixes,
        "kanji_high_risk_hints": kanji_high_risk_hints,
        "sfx_presets": sfx_presets,
    }


_BOOT_SETTINGS = load_daemon_settings()
DEFAULT_QUEUE_ROOT: Path = _BOOT_SETTINGS["queue_root"]
DEFAULT_OUTPUT_ROOT: Path = _BOOT_SETTINGS["output_root"]
DEFAULT_DISPATCH_MAIN_DIR: Path = _BOOT_SETTINGS["dispatch_main_dir"]
DEFAULT_DISPATCH_GROUP_BOT_DIR: Path = _BOOT_SETTINGS["dispatch_group_bot_dir"]
DEFAULT_QQ_RUNTIME_DIR: Path = _BOOT_SETTINGS["qq_runtime_dir"]
DEFAULT_DISPATCH_CTL: Path = _BOOT_SETTINGS["dispatch_ctl_path"]
DEFAULT_WAKE_NOTIFY_SCRIPT: Path = _BOOT_SETTINGS["wake_notify_script"]
DEFAULT_NODE24_EXE: Path = _BOOT_SETTINGS["node_exe"]
DEFAULT_SFX_DIR: Path = _BOOT_SETTINGS["sfx_dir"]
VOICE_ALIASES: dict[str, dict[str, str]] = _BOOT_SETTINGS["voice_aliases"]
CUSTOM_VOICE_FAILOVER_PAIRS: dict[tuple[str, str], tuple[str, str]] = _BOOT_SETTINGS["custom_voice_failover_pairs"]

CLOSING_TAG_RE = re.compile(
    r"</\s*(singing|whispering|breath|giggle|sigh|laughing|crying|panting|chuckle|shouting)\s*>",
    flags=re.IGNORECASE,
)

PAN_PRESETS: dict[str, float] = {
    "hard_left": -1.0,
    "left": -0.75,
    "l": -0.75,
    "soft_left": -0.45,
    "ml": -0.55,
    "mid_left": -0.55,
    "cl": -0.35,
    "center_left": -0.35,
    "center": 0.0,
    "centre": 0.0,
    "c": 0.0,
    "mid": 0.0,
    "cr": 0.35,
    "center_right": 0.35,
    "soft_right": 0.45,
    "mr": 0.55,
    "mid_right": 0.55,
    "right": 0.75,
    "r": 0.75,
    "hard_right": 1.0,
}

# Equal-energy binaural crossfeed matrix (prevents center +3dB loudness jump & fatiguing hard-L/R)
BINAURAL_360_PAN_MAP: dict[str, tuple[float, float]] = {
    "hard_left": (1.00, 0.04),
    "l": (0.96, 0.16),
    "left": (0.96, 0.16),
    "ml": (0.86, 0.38),
    "mid_left": (0.86, 0.38),
    "soft_left": (0.86, 0.38),
    "cl": (0.82, 0.52),
    "center_left": (0.82, 0.52),
    "c": (0.72, 0.72),
    "center": (0.72, 0.72),
    "centre": (0.72, 0.72),
    "mid": (0.72, 0.72),
    "cr": (0.52, 0.82),
    "center_right": (0.52, 0.82),
    "mr": (0.38, 0.86),
    "mid_right": (0.38, 0.86),
    "soft_right": (0.38, 0.86),
    "r": (0.16, 0.96),
    "right": (0.16, 0.96),
    "hard_right": (0.04, 1.00),
}

OPPOSITE_EAR_MAP: dict[str, list[str]] = {
    "l": ["r", "mr"],
    "hard_left": ["r", "mr"],
    "ml": ["r", "mr"],
    "cl": ["r", "mr"],
    "c": ["l", "r"],
    "cr": ["l", "ml"],
    "mr": ["l", "ml"],
    "r": ["l", "ml"],
    "hard_right": ["l", "ml"],
}

ANTIGRAVITY_UUID_RE = re.compile(r"^[a-f0-9-]{36}$", flags=re.IGNORECASE)

DEFAULT_SAFE_ASMR_NORMALIZE: dict[str, Any] = {
    "mode": "safe_asmr",
    "mean_threshold_db": -26.5,
    "max_threshold_db": -4.0,
    "max_boost_db": 6.0,
    "target_peak_db": -2.5,
    "target_mean_db": -23.0,
    "min_apply_db": 0.5,
}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def safe_job_id(raw: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", str(raw or "").strip()).strip("._-")
    return cleaned or f"tts_{int(time.time() * 1000)}"


def atomic_write_json(dest: Path, data: Any) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".tmp_{dest.stem}_", suffix=".json", dir=str(dest.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        tmp_path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp_path, dest)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def find_ffmpeg() -> str:
    env_p = os.environ.get("FFMPEG_PATH", "").strip()
    if env_p and Path(env_p).is_file():
        return str(Path(env_p))
    exe = shutil.which("ffmpeg")
    if exe:
        return exe
    cfg_p = load_daemon_settings().get("ffmpeg_path")
    if isinstance(cfg_p, Path) and cfg_p.is_file():
        return str(cfg_p)
    raise RuntimeError("ffmpeg binary not found in PATH or config.json (queue_daemon.ffmpeg_path).")


def find_ffprobe() -> str:
    env_p = os.environ.get("FFPROBE_PATH", "").strip()
    if env_p and Path(env_p).is_file():
        return str(Path(env_p))
    exe = shutil.which("ffprobe")
    if exe:
        return exe
    cfg_p = load_daemon_settings().get("ffprobe_path")
    if isinstance(cfg_p, Path) and cfg_p.is_file():
        return str(cfg_p)
    raise RuntimeError("ffprobe binary not found in PATH or config.json (queue_daemon.ffprobe_path).")


def run_subprocess(cmd: list[str], *, timeout: int = 180, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    kwargs: dict[str, Any] = {
        "capture_output": True,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
        "timeout": timeout,
    }
    if env is not None:
        kwargs["env"] = env
    if sys.platform == "win32":
        kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    return subprocess.run(cmd, **kwargs)


class SingleInstanceLock:
    """Windows named mutex + PID file lock scoped to queue_dir."""

    def __init__(self, queue_dir: Path) -> None:
        self.queue_dir = queue_dir.resolve()
        self.runtime_dir = self.queue_dir / "runtime"
        self.pid_path = self.runtime_dir / "daemon.pid"
        digest = hashlib.sha256(str(self.queue_dir).lower().encode("utf-8")).hexdigest()[:12]
        self.mutex_name = f"Local\\AistudioTtsQueueDaemon_{digest}"
        self._handle: Any = None
        self._lock_file: Any = None

    def acquire(self) -> bool:
        self.runtime_dir.mkdir(parents=True, exist_ok=True)
        if sys.platform == "win32":
            kernel32 = ctypes.windll.kernel32
            kernel32.CreateMutexW.argtypes = [ctypes.c_void_p, ctypes.c_bool, ctypes.c_wchar_p]
            kernel32.CreateMutexW.restype = ctypes.c_void_p
            kernel32.GetLastError.restype = ctypes.c_uint32
            handle = kernel32.CreateMutexW(None, False, self.mutex_name)
            if not handle:
                return False
            err = kernel32.GetLastError()
            if err == 183:  # ERROR_ALREADY_EXISTS
                kernel32.CloseHandle(handle)
                return False
            self._handle = handle
        else:
            import fcntl

            lock_path = self.runtime_dir / "daemon.lock"
            fh = lock_path.open("w", encoding="utf-8")
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                fh.close()
                return False
            self._lock_file = fh

        atomic_write_json(
            self.pid_path,
            {
                "pid": os.getpid(),
                "queue_dir": str(self.queue_dir),
                "mutex_name": self.mutex_name,
                "started_at": utc_now_iso(),
            },
        )
        return True

    def release(self) -> None:
        if sys.platform == "win32" and self._handle:
            try:
                ctypes.windll.kernel32.CloseHandle(self._handle)
            except Exception:
                pass
            self._handle = None
        if self._lock_file is not None:
            try:
                self._lock_file.close()
            except Exception:
                pass
            self._lock_file = None
        if self.pid_path.exists():
            try:
                data = json.loads(self.pid_path.read_text(encoding="utf-8"))
                if int(data.get("pid", -1)) == os.getpid():
                    self.pid_path.unlink(missing_ok=True)
            except Exception:
                pass


class RotatingLogger:
    def __init__(self, log_path: Path, max_bytes: int = 2 * 1024 * 1024, backups: int = 3) -> None:
        self.log_path = log_path
        self.max_bytes = max_bytes
        self.backups = backups

    def log(self, level: str, event: str, data: Any = None) -> None:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            if self.log_path.exists() and self.log_path.stat().st_size >= self.max_bytes:
                for i in range(self.backups - 1, 0, -1):
                    src = self.log_path.with_name(f"{self.log_path.name}.{i}")
                    dst = self.log_path.with_name(f"{self.log_path.name}.{i + 1}")
                    if src.exists():
                        os.replace(src, dst)
                os.replace(self.log_path, self.log_path.with_name(f"{self.log_path.name}.1"))
        except OSError:
            pass
        detail = ""
        if data is not None:
            detail = " " + (data if isinstance(data, str) else json.dumps(data, ensure_ascii=False))
        line = f"[{utc_now_iso()}] [{level}] {event}{detail}\n"
        try:
            with self.log_path.open("a", encoding="utf-8") as fh:
                fh.write(line)
        except OSError:
            pass


def resolve_voice_and_key(
    voice: Any,
    key_name: Any,
    *,
    default_voice: str | None = None,
    default_key_name: str | None = "key1",
    voice_aliases: dict[str, dict[str, str]] | None = None,
) -> tuple[str, str | None, str | None]:
    """Resolve voice alias and paired key_name safely."""
    settings = load_daemon_settings() if (default_voice is None or voice_aliases is None) else {}
    aliases = voice_aliases if voice_aliases is not None else settings.get("voice_aliases", {})
    eff_default_voice = str(default_voice or settings.get("default_voice") or "Leda").strip() or "Leda"

    raw_voice = str(voice or "").strip()
    raw_key = str(key_name or "").strip() or None
    alias_label = None

    if not raw_voice:
        raw_voice = eff_default_voice

    alias_entry = aliases.get(raw_voice.lower())
    if alias_entry:
        resolved_voice = alias_entry["voice"]
        alias_label = alias_entry["label"]
        resolved_key = raw_key or alias_entry["key_name"]
    else:
        resolved_voice = raw_voice
        resolved_key = raw_key or default_key_name
        # Auto-bind known custom voice IDs if key_name omitted
        if resolved_key is None:
            for info in aliases.values():
                if info["voice"] == resolved_voice:
                    resolved_key = info["key_name"]
                    alias_label = info["label"]
                    break

    return resolved_voice, resolved_key, alias_label


def parse_pan_spec(raw_pan: Any, *, pan_profile: str = "standard") -> dict[str, Any] | None:
    """Parse segment pan specification into static (-1.0..1.0), explicit (L,R) matrix, or dynamic sweep."""
    if raw_pan is None:
        return None
    if isinstance(raw_pan, bool):
        raise ValueError(f"Invalid pan value: {raw_pan}")
    prof = str(pan_profile or "standard").strip().lower()
    if isinstance(raw_pan, (list, tuple)) and len(raw_pan) == 2:
        lg, rg = float(raw_pan[0]), float(raw_pan[1])
        if not (math.isfinite(lg) and math.isfinite(rg) and 0.0 <= lg <= 1.5 and 0.0 <= rg <= 1.5):
            raise ValueError(f"Explicit [L, R] pan gains must be in [0.0, 1.5], got {raw_pan}")
        return {"kind": "matrix", "l": round(lg, 4), "r": round(rg, 4), "pos": "custom"}
    if isinstance(raw_pan, (int, float)):
        val = float(raw_pan)
        if not math.isfinite(val) or val < -1.0 or val > 1.0:
            raise ValueError(f"Numeric pan must be in [-1.0, 1.0], got {raw_pan}")
        if prof == "binaural_360":
            # Smooth equal-energy crossfeed mapping [-1..1] -> L/R gains around ~0.96/0.16..0.72/0.72..0.16/0.96
            theta = (val + 1.0) * math.pi / 4.0
            lg = round(max(0.14, min(0.98, math.cos(theta) * 1.02)), 4)
            rg = round(max(0.14, min(0.98, math.sin(theta) * 1.02)), 4)
            pos = "l" if val <= -0.6 else ("ml" if val <= -0.2 else ("r" if val >= 0.6 else ("mr" if val >= 0.2 else "c")))
            return {"kind": "matrix", "l": lg, "r": rg, "pos": pos}
        return {"kind": "static", "value": round(val, 4), "pos": "c"}
    s = str(raw_pan).strip()
    if not s:
        return None
    s_low = s.lower()
    if s_low.startswith("pan=stereo|") or ("c0=" in s_low and "c1=" in s_low):
        expr = s if s_low.startswith("pan=stereo|") else f"pan=stereo|{s}"
        return {"kind": "raw", "expr": expr, "pos": "custom"}
    if s_low in ("sweep_lr", "left_to_right", "l2r"):
        return {"kind": "sweep", "direction": "lr", "pos": "c"}
    if s_low in ("sweep_rl", "right_to_left", "r2l"):
        return {"kind": "sweep", "direction": "rl", "pos": "c"}
    if prof == "binaural_360" and s_low in BINAURAL_360_PAN_MAP:
        lg, rg = BINAURAL_360_PAN_MAP[s_low]
        norm_pos = (
            "l" if s_low in ("l", "left") else
            "r" if s_low in ("r", "right") else
            "ml" if s_low in ("ml", "mid_left", "soft_left") else
            "mr" if s_low in ("mr", "mid_right", "soft_right") else
            "cl" if s_low in ("cl", "center_left") else
            "cr" if s_low in ("cr", "center_right") else
            "c" if s_low in ("c", "center", "centre", "mid") else s_low
        )
        return {"kind": "matrix", "l": lg, "r": rg, "pos": norm_pos}
    if s_low in PAN_PRESETS:
        norm_pos = (
            "l" if s_low in ("l", "left", "hard_left") else
            "r" if s_low in ("r", "right", "hard_right") else
            "ml" if s_low in ("ml", "mid_left", "soft_left") else
            "mr" if s_low in ("mr", "mid_right", "soft_right") else
            "cl" if s_low in ("cl", "center_left") else
            "cr" if s_low in ("cr", "center_right") else "c"
        )
        return {"kind": "static", "value": PAN_PRESETS[s_low], "pos": norm_pos}
    try:
        val = float(s_low)
        if not math.isfinite(val) or val < -1.0 or val > 1.0:
            raise ValueError
        return parse_pan_spec(val, pan_profile=prof)
    except ValueError as exc:
        raise ValueError(
            f"Unsupported pan '{raw_pan}'. Expected -1.0..1.0, [L,R], L/ML/CL/C/CR/MR/R, left/right/center/soft_left/soft_right/hard_left/hard_right/sweep_lr/sweep_rl."
        ) from exc


def sanitize_segment_text(
    text: str,
    *,
    language_code: str | None,
    auto_fix_tags: bool = True,
    strict_tags: bool = False,
    auto_fix_kana: str | bool = "safe",
    custom_kana_replacements: dict[str, str] | None = None,
    kanji_safe_fixes: dict[str, str] | None = None,
    kanji_high_risk_hints: dict[str, str] | None = None,
    seg_label: str = "seg",
) -> tuple[str, list[str]]:
    """Validate and optionally auto-fix known Gemini TTS text pitfalls.

    `auto_fix_kana` supports:
    - "safe" (or True, default): auto-fixes configured safe kanji replacements; warns on high-risk kanji without altering tone.
    - "aggressive": auto-fixes both safe + high-risk kanji dictionary to hiragana.
    - "off" (or False): warns only, zero text mutation.
    """
    warnings: list[str] = []
    out = str(text or "")

    # 1. Closing tags (e.g., </singing>) break Gemini 3.8 prosody or get read aloud
    closing_hits = CLOSING_TAG_RE.findall(out)
    if closing_hits:
        tags_str = ", ".join(sorted({f"</{h.lower()}>" for h in closing_hits}))
        if strict_tags:
            raise ValueError(f"{seg_label}: forbidden closing TTS tag(s) detected: {tags_str}")
        if auto_fix_tags:
            out = CLOSING_TAG_RE.sub("", out)
            out = re.sub(r"[ \t]{2,}", " ", out).strip()
            warnings.append(f"{seg_label}: stripped closing TTS tag(s) ({tags_str})")
        else:
            warnings.append(f"{seg_label}: closing TTS tag(s) present ({tags_str})")

    # 2. Japanese kanji misread protection
    if isinstance(auto_fix_kana, bool):
        kana_mode = "safe" if auto_fix_kana else "off"
    else:
        kana_mode = str(auto_fix_kana or "safe").strip().lower()
        if kana_mode not in ("safe", "aggressive", "off"):
            kana_mode = "safe"

    is_ja = (language_code or "ja-JP").lower().startswith("ja")
    if is_ja:
        cfg_settings = load_daemon_settings() if (kanji_safe_fixes is None or kanji_high_risk_hints is None) else {}
        base_safe = kanji_safe_fixes if kanji_safe_fixes is not None else cfg_settings.get("kanji_safe_fixes", DEFAULT_KANJI_SAFE_FIXES)
        high_risk_map = (
            kanji_high_risk_hints
            if kanji_high_risk_hints is not None
            else cfg_settings.get("kanji_high_risk_hints", HIGH_RISK_JA_KANJI_HINTS)
        )
        safe_map = dict(base_safe)
        if isinstance(custom_kana_replacements, dict):
            for k, v in custom_kana_replacements.items():
                if str(k).strip() and str(v).strip():
                    safe_map[str(k)] = str(v)

        for kanji, kana in safe_map.items():
            if kanji in out:
                if kana_mode in ("safe", "aggressive"):
                    out = out.replace(kanji, kana)
                    warnings.append(f"{seg_label}: auto-replaced '{kanji}' -> '{kana}' for ja-JP pronunciation safety")
                else:
                    warnings.append(f"{seg_label}: kanji '{kanji}' may be misread in ja-JP (prefer '{kana}')")

        for kanji, kana in high_risk_map.items():
            if kanji in out:
                if kana_mode == "aggressive":
                    out = out.replace(kanji, kana)
                    warnings.append(f"{seg_label}: aggressively replaced '{kanji}' -> '{kana}'")
                else:
                    warnings.append(f"{seg_label}: high-risk ja-JP kanji '{kanji}' (consider kana '{kana}')")

    return out, warnings


def analyze_audio(wav_path: Path, *, detect_silence: bool = True) -> dict[str, Any]:
    """Measure duration, sample rate, channels, mean/max dB, and optional silence gaps."""
    ffmpeg = find_ffmpeg()
    ffprobe = find_ffprobe()

    probe = run_subprocess(
        [
            ffprobe,
            "-v",
            "error",
            "-show_entries",
            "format=duration:stream=sample_rate,channels,codec_name",
            "-of",
            "json",
            str(wav_path),
        ],
        timeout=30,
    )
    if probe.returncode != 0:
        raise RuntimeError(f"ffprobe failed for {wav_path}: {probe.stderr.strip()}")
    pdata = json.loads(probe.stdout or "{}")
    fmt = pdata.get("format") or {}
    streams = pdata.get("streams") or []
    s0 = streams[0] if streams else {}
    duration_sec = round(float(fmt.get("duration") or 0.0), 2)
    sample_rate = int(s0.get("sample_rate") or 24000)
    channels = int(s0.get("channels") or 1)
    codec_name = str(s0.get("codec_name") or "pcm_s16le")

    vol = run_subprocess(
        [ffmpeg, "-hide_banner", "-i", str(wav_path), "-af", "volumedetect", "-f", "null", "-"],
        timeout=60,
    )
    mean_v = -99.0
    max_v = -99.0
    for line in (vol.stderr or "").splitlines():
        if "mean_volume:" in line:
            try:
                mean_v = float(line.split("mean_volume:")[1].split("dB")[0].strip())
            except ValueError:
                pass
        elif "max_volume:" in line:
            try:
                max_v = float(line.split("max_volume:")[1].split("dB")[0].strip())
            except ValueError:
                pass

    silence_events: list[dict[str, float]] = []
    if detect_silence:
        sd = run_subprocess(
            [
                ffmpeg,
                "-hide_banner",
                "-i",
                str(wav_path),
                "-af",
                "silencedetect=noise=-42dB:d=0.35",
                "-f",
                "null",
                "-",
            ],
            timeout=60,
        )
        cur_start: float | None = None
        for line in (sd.stderr or "").splitlines():
            m_start = re.search(r"silence_start:\s*([0-9.]+)", line)
            if m_start:
                cur_start = round(float(m_start.group(1)), 2)
            m_end = re.search(r"silence_end:\s*([0-9.]+)\s*\|\s*silence_duration:\s*([0-9.]+)", line)
            if m_end:
                silence_events.append(
                    {
                        "start": cur_start if cur_start is not None else 0.0,
                        "end": round(float(m_end.group(1)), 2),
                        "duration": round(float(m_end.group(2)), 2),
                    }
                )
                cur_start = None
        if cur_start is not None and duration_sec > cur_start:
            silence_events.append(
                {
                    "start": cur_start,
                    "end": duration_sec,
                    "duration": round(duration_sec - cur_start, 2),
                }
            )

    return {
        "duration_seconds": duration_sec,
        "sample_rate_hz": sample_rate,
        "channels": channels,
        "codec": codec_name,
        "mean_volume_db": round(mean_v, 2),
        "max_volume_db": round(max_v, 2),
        "silence_events": silence_events,
        "bytes": wav_path.stat().st_size,
    }


def _atempo_chain(speed: float) -> list[str]:
    if abs(speed - 1.0) < 1e-4:
        return []
    val = max(0.25, min(4.0, float(speed)))
    filters: list[str] = []
    while val > 2.0:
        filters.append("atempo=2.0")
        val /= 2.0
    while val < 0.5:
        filters.append("atempo=0.5")
        val /= 0.5
    filters.append(f"atempo={val:.4f}")
    return filters


def _normalize_config(raw: Any) -> dict[str, Any]:
    if raw is None:
        return dict(DEFAULT_SAFE_ASMR_NORMALIZE)
    if isinstance(raw, str):
        return {**DEFAULT_SAFE_ASMR_NORMALIZE, "mode": raw.strip().lower()}
    if isinstance(raw, dict):
        merged = dict(DEFAULT_SAFE_ASMR_NORMALIZE)
        merged.update(raw)
        merged["mode"] = str(merged.get("mode") or "safe_asmr").strip().lower()
        return merged
    raise ValueError(f"Invalid normalize config: {raw}")


def _compute_auto_boost_db(mean_v: float, max_v: float, norm_cfg: dict[str, Any]) -> tuple[float, str | None]:
    mode = norm_cfg["mode"]
    if mode in ("none", "off", "disabled"):
        return 0.0, None
    if mode == "safe_asmr":
        mean_th = float(norm_cfg.get("mean_threshold_db", -26.5))
        max_th = float(norm_cfg.get("max_threshold_db", -4.0))
        max_boost = float(norm_cfg.get("max_boost_db", 6.0))
        target_peak = float(norm_cfg.get("target_peak_db", -2.5))
        target_mean = float(norm_cfg.get("target_mean_db", -23.0))
        min_apply = float(norm_cfg.get("min_apply_db", 0.5))
        if mean_v < mean_th and max_v < max_th:
            boost = min(max_boost, target_peak - max_v, target_mean - mean_v)
            if boost > min_apply:
                return round(boost, 2), f"volume={boost:.2f}dB"
        return 0.0, None
    if mode == "target_mean":
        target_mean = float(norm_cfg.get("target_mean_db", -27.5))
        max_boost = float(norm_cfg.get("max_boost_db", 6.0))
        max_cut = float(norm_cfg.get("max_cut_db", 8.0))
        target_peak = float(norm_cfg.get("target_peak_db", -2.0))
        min_apply = float(norm_cfg.get("min_apply_db", 0.3))
        desired = target_mean - mean_v
        if desired > 0:
            diff = min(max_boost, desired, target_peak - max_v)
        else:
            diff = max(-max_cut, desired)
        if abs(diff) > min_apply:
            return round(diff, 2), f"volume={diff:.2f}dB"
        return 0.0, None
    if mode == "peak":
        target_peak = float(norm_cfg.get("target_peak_db", -1.5))
        max_boost = float(norm_cfg.get("max_boost_db", 12.0))
        diff = max(-12.0, min(max_boost, target_peak - max_v))
        if abs(diff) > 0.3:
            return round(diff, 2), f"volume={diff:.2f}dB"
        return 0.0, None
    if mode == "loudnorm":
        i_val = float(norm_cfg.get("target_i", -18.0))
        tp_val = float(norm_cfg.get("target_tp", -1.5))
        lra_val = float(norm_cfg.get("target_lra", 11.0))
        return 0.0, f"loudnorm=I={i_val:.1f}:TP={tp_val:.1f}:LRA={lra_val:.1f}"
    if mode == "fixed":
        g = float(norm_cfg.get("gain_db", 0.0))
        if abs(g) > 0.05:
            return round(g, 2), f"volume={g:.2f}dB"
        return 0.0, None
    raise ValueError(f"Unsupported normalize mode '{mode}'. Expected safe_asmr|target_mean|peak|loudnorm|fixed|none.")


def _vocal_preset_filters(preset: str | None) -> list[str]:
    p = str(preset or "none").strip().lower()
    if p in ("", "none", "off"):
        return []
    if p == "whisper_clean":
        return ["highpass=f=85", "lowpass=f=13200"]
    if p == "asmr_dry":
        return [
            "highpass=f=75",
            "equalizer=f=280:t=q:w=1.2:g=-2.0",
            "equalizer=f=3600:t=q:w=1.6:g=-3.5",
            "treble=g=2.5:f=9500",
            "acompressor=threshold=-24dB:ratio=2.0:attack=35:release=160:makeup=1.4",
        ]
    if p == "warm":
        return [
            "highpass=f=65",
            "equalizer=f=240:t=q:w=1.0:g=1.5",
            "equalizer=f=4200:t=q:w=1.4:g=-1.8",
            "acompressor=threshold=-20dB:ratio=2.0:attack=25:release=150:makeup=1.25",
        ]
    raise ValueError(f"Unsupported vocal_preset '{preset}'. Expected none|whisper_clean|asmr_dry|warm.")


def _pan_filters(pan_spec: dict[str, Any] | None, duration_sec: float) -> list[str]:
    if not pan_spec:
        return ["aformat=channel_layouts=stereo"]
    kind = pan_spec.get("kind")
    if kind == "raw":
        return [str(pan_spec["expr"])]
    if kind == "matrix":
        return [f"pan=stereo|c0={float(pan_spec['l']):.4f}*c0|c1={float(pan_spec['r']):.4f}*c0"]
    if kind == "static":
        p = float(pan_spec["value"])
        if p <= 0.0:
            l_gain = 1.0
            r_gain = max(0.0, 1.0 + p)
        else:
            l_gain = max(0.0, 1.0 - p)
            r_gain = 1.0
        return [f"pan=stereo|c0={l_gain:.4f}*c0|c1={r_gain:.4f}*c0"]
    # Dynamic stereo sweep across segment duration
    dur = max(0.5, float(duration_sec or 1.0))
    if pan_spec["direction"] == "lr":
        return [
            "pan=stereo|c0=c0|c1=c0",
            f"aeval='val(0)*(1-0.75*min(1,t/{dur:.3f}))|val(1)*(0.25+0.75*min(1,t/{dur:.3f}))'",
        ]
    return [
        "pan=stereo|c0=c0|c1=c0",
        f"aeval='val(0)*(0.25+0.75*min(1,t/{dur:.3f}))|val(1)*(1-0.75*min(1,t/{dur:.3f}))'",
    ]


def _tame_clicks_filter(tame_clicks: Any) -> str | None:
    if not tame_clicks:
        return None
    limit = 0.50
    attack = 2.0
    release = 35.0
    if isinstance(tame_clicks, dict):
        limit = max(0.05, min(0.98, float(tame_clicks.get("limit", 0.50))))
        attack = max(0.1, float(tame_clicks.get("attack", 2.0)))
        release = max(5.0, float(tame_clicks.get("release", 35.0)))
    elif isinstance(tame_clicks, (int, float)) and not isinstance(tame_clicks, bool):
        limit = max(0.05, min(0.98, float(tame_clicks)))
    return f"alimiter=limit={limit:.3f}:attack={attack:g}:release={release:g}:level=disabled"


def process_segment_audio(
    raw_wav: Path,
    proc_wav: Path,
    *,
    target_sample_rate: int,
    target_channels: int,
    normalize_cfg: dict[str, Any],
    gain_db: float | None = None,
    pan_spec: dict[str, Any] | None = None,
    speed: float | None = None,
    trim_silence: bool | str | dict[str, Any] = False,
    fade_in_ms: int = 0,
    fade_out_ms: int = 0,
    vocal_preset: str | None = None,
    tame_clicks: Any = False,
) -> dict[str, Any]:
    """Run full per-segment FFmpeg DSP chain non-destructively (raw_wav -> proc_wav)."""
    ffmpeg = find_ffmpeg()
    raw_stats = analyze_audio(raw_wav, detect_silence=False)
    filters: list[str] = []

    preset_low = str(vocal_preset or "none").strip().lower()
    is_whisper_clean = preset_low == "whisper_clean"

    # 1. Vocal preset first when whisper_clean (band-limit before click tamer & gain)
    if is_whisper_clean:
        filters.extend(_vocal_preset_filters(vocal_preset))

    # 2. Optional click/lip-smack peak tamer BEFORE gain boost
    click_flt = _tame_clicks_filter(tame_clicks)
    if click_flt:
        filters.append(click_flt)

    # 3. Optional tempo/speed change
    if speed is not None and abs(float(speed) - 1.0) > 1e-4:
        filters.extend(_atempo_chain(float(speed)))

    # 4. Gain / Normalization
    boost_applied = 0.0
    if gain_db is not None:
        g = float(gain_db)
        if abs(g) > 0.05:
            filters.append(f"volume={g:.2f}dB")
            boost_applied = round(g, 2)
    else:
        # When click tamer ran, peak headroom is lower so target_mean works cleanly even on wet spikes
        eff_max_v = min(raw_stats["max_volume_db"], -6.0) if click_flt else raw_stats["max_volume_db"]
        boost_applied, norm_filter = _compute_auto_boost_db(
            raw_stats["mean_volume_db"],
            eff_max_v,
            normalize_cfg,
        )
        if norm_filter:
            filters.append(norm_filter)

    # 5. Vocal preset (asmr_dry / warm) after gain
    if not is_whisper_clean:
        filters.extend(_vocal_preset_filters(vocal_preset))

    # 6. Optional leading/trailing silence trim (after gain/EQ; whisper mode uses gentle -58dB threshold)
    eff_trim = trim_silence
    if not eff_trim and is_whisper_clean:
        eff_trim = {"threshold_db": -58.0, "min_duration_sec": 0.05}
    if eff_trim:
        th = -58.0 if str(eff_trim).strip().lower() == "whisper" else -45.0
        dur_s = 0.05
        if isinstance(eff_trim, dict):
            th = float(eff_trim.get("threshold_db", -45.0))
            dur_s = float(eff_trim.get("min_duration_sec", 0.05))
        filters.extend(
            [
                f"silenceremove=start_periods=1:start_duration={dur_s:.3f}:start_threshold={th:.1f}dB:detection=peak",
                "areverse",
                f"silenceremove=start_periods=1:start_duration={dur_s:.3f}:start_threshold={th:.1f}dB:detection=peak",
                "areverse",
            ]
        )

    # 7. Estimate post-speed duration for fade_out & sweep
    eff_speed = float(speed) if (speed is not None and float(speed) > 0) else 1.0
    est_dur = max(0.1, raw_stats["duration_seconds"] / eff_speed)

    # 8. Fade in / out (whisper_clean defaults to smooth 40ms fade-in)
    eff_fade_in = int(fade_in_ms or 0)
    if eff_fade_in == 0 and is_whisper_clean:
        eff_fade_in = 40
    if eff_fade_in > 0:
        filters.append(f"afade=t=in:st=0:d={eff_fade_in / 1000.0:.3f}")
    if fade_out_ms and int(fade_out_ms) > 0:
        d_out = min(est_dur * 0.5, int(fade_out_ms) / 1000.0)
        st_out = max(0.0, est_dur - d_out)
        filters.append(f"afade=t=out:st={st_out:.3f}:d={d_out:.3f}")

    # 9. Stereo pan or channel formatting
    if target_channels == 2:
        filters.extend(_pan_filters(pan_spec, est_dur))

    # 10. Gentle limiter if any positive gain or vocal chain was applied
    if boost_applied > 0.0 or (vocal_preset and preset_low not in ("", "none", "off")):
        filters.append("alimiter=limit=0.95")

    proc_wav.parent.mkdir(parents=True, exist_ok=True)
    tmp_wav = proc_wav.with_name(f".tmp_{proc_wav.name}")
    cmd = [ffmpeg, "-y", "-v", "error", "-i", str(raw_wav)]
    if filters:
        cmd.extend(["-af", ",".join(filters)])
    cmd.extend(
        [
            "-ar",
            str(target_sample_rate),
            "-ac",
            str(target_channels),
            "-c:a",
            "pcm_s16le",
            str(tmp_wav),
        ]
    )
    res = run_subprocess(cmd, timeout=180)
    if res.returncode != 0 or not tmp_wav.is_file():
        tmp_wav.unlink(missing_ok=True)
        raise RuntimeError(f"ffmpeg segment DSP failed for {raw_wav.name}: {res.stderr.strip()}")
    os.replace(tmp_wav, proc_wav)

    post_stats = analyze_audio(proc_wav, detect_silence=True)
    post_boost_applied = 0.0
    # Post-DSP safe_asmr loudness compensation (prevents compressor/pan attenuation drop)
    if gain_db is None and normalize_cfg.get("mode") == "safe_asmr":
        max_total_boost = float(normalize_cfg.get("max_boost_db", 6.0))
        rem_budget = max(0.0, max_total_boost - max(0.0, boost_applied))
        if rem_budget > 0.5:
            post_norm = {**normalize_cfg, "max_boost_db": rem_budget}
            p_boost, p_filter = _compute_auto_boost_db(
                post_stats["mean_volume_db"],
                post_stats["max_volume_db"],
                post_norm,
            )
            if p_filter and p_boost > 0.5:
                tmp_post = proc_wav.with_name(f".tmp_post_{proc_wav.name}")
                res_post = run_subprocess(
                    [
                        ffmpeg,
                        "-y",
                        "-v",
                        "error",
                        "-i",
                        str(proc_wav),
                        "-af",
                        f"{p_filter},alimiter=limit=0.95",
                        "-ar",
                        str(target_sample_rate),
                        "-ac",
                        str(target_channels),
                        "-c:a",
                        "pcm_s16le",
                        str(tmp_post),
                    ],
                    timeout=180,
                )
                if res_post.returncode == 0 and tmp_post.is_file():
                    os.replace(tmp_post, proc_wav)
                    post_boost_applied = round(p_boost, 2)
                    post_stats = analyze_audio(proc_wav, detect_silence=True)
                else:
                    tmp_post.unlink(missing_ok=True)

    post_stats["boost_applied_db"] = round(boost_applied + post_boost_applied, 2)
    post_stats["post_boost_applied_db"] = post_boost_applied
    post_stats["raw_mean_volume_db"] = raw_stats["mean_volume_db"]
    post_stats["raw_max_volume_db"] = raw_stats["max_volume_db"]
    return post_stats


def _generate_silence_wav(out_path: Path, duration_ms: int, sample_rate: int, channels: int) -> Path:
    ffmpeg = find_ffmpeg()
    cl = "stereo" if channels == 2 else "mono"
    sec = max(0.01, int(duration_ms) / 1000.0)
    res = run_subprocess(
        [
            ffmpeg,
            "-y",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            f"anullsrc=r={sample_rate}:cl={cl}",
            "-t",
            f"{sec:.3f}",
            "-c:a",
            "pcm_s16le",
            str(out_path),
        ],
        timeout=30,
    )
    if res.returncode != 0 or not out_path.is_file():
        raise RuntimeError(f"Failed generating silence wav: {res.stderr.strip()}")
    return out_path


def stitch_segments(
    seg_wavs: list[Path],
    out_wav: Path,
    *,
    work_dir: Path,
    sample_rate: int,
    channels: int,
    gap_ms_list: list[int],
    crossfade_ms: int = 0,
) -> Path:
    """Stitch processed segment WAVs with per-gap silence pads or acrossfade."""
    ffmpeg = find_ffmpeg()
    out_wav.parent.mkdir(parents=True, exist_ok=True)

    if len(seg_wavs) == 1:
        shutil.copy2(seg_wavs[0], out_wav)
        return out_wav

    tmp_out = out_wav.with_name(f".tmp_{out_wav.name}")
    if crossfade_ms and int(crossfade_ms) > 0:
        d_sec = max(0.02, int(crossfade_ms) / 1000.0)
        cmd = [ffmpeg, "-y", "-v", "error"]
        for sp in seg_wavs:
            cmd.extend(["-i", str(sp)])
        fc_parts: list[str] = []
        prev_label = "[0:a]"
        for i in range(1, len(seg_wavs)):
            out_label = "[out]" if i == len(seg_wavs) - 1 else f"[cf{i}]"
            fc_parts.append(f"{prev_label}[{i}:a]acrossfade=d={d_sec:.3f}:c1=tri:c2=tri{out_label}")
            prev_label = out_label
        cmd.extend(
            [
                "-filter_complex",
                ";".join(fc_parts),
                "-map",
                "[out]",
                "-ar",
                str(sample_rate),
                "-ac",
                str(channels),
                "-c:a",
                "pcm_s16le",
                str(tmp_out),
            ]
        )
        res = run_subprocess(cmd, timeout=180)
        if res.returncode != 0 or not tmp_out.is_file():
            tmp_out.unlink(missing_ok=True)
            raise RuntimeError(f"ffmpeg acrossfade stitch failed: {res.stderr.strip()}")
        os.replace(tmp_out, out_wav)
        return out_wav

    # Lossless concat with per-segment silence gaps
    sil_cache: dict[int, Path] = {}
    concat_lines: list[str] = []
    for i, sp in enumerate(seg_wavs):
        concat_lines.append(f"file '{sp.resolve().as_posix()}'")
        if i < len(seg_wavs) - 1:
            g_ms = int(gap_ms_list[i]) if i < len(gap_ms_list) else 0
            if g_ms > 0:
                if g_ms not in sil_cache:
                    sil_path = work_dir / f"sil_{g_ms}ms_{sample_rate}_{channels}ch.wav"
                    sil_cache[g_ms] = _generate_silence_wav(sil_path, g_ms, sample_rate, channels)
                concat_lines.append(f"file '{sil_cache[g_ms].resolve().as_posix()}'")

    concat_list = work_dir / "concat_list.txt"
    concat_list.write_text("\n".join(concat_lines) + "\n", encoding="utf-8")
    res = run_subprocess(
        [
            ffmpeg,
            "-y",
            "-v",
            "error",
            "-f",
            "concat",
            "-safe",
            "0",
            "-i",
            str(concat_list),
            "-ar",
            str(sample_rate),
            "-ac",
            str(channels),
            "-c:a",
            "pcm_s16le",
            str(tmp_out),
        ],
        timeout=180,
    )
    if res.returncode != 0 or not tmp_out.is_file():
        tmp_out.unlink(missing_ok=True)
        raise RuntimeError(f"ffmpeg concat stitch failed: {res.stderr.strip()}")
    os.replace(tmp_out, out_wav)
    return out_wav


def apply_master_mix_and_encode(
    voice_wav: Path,
    final_output: Path,
    *,
    sample_rate: int,
    channels: int,
    bgm_cfg: dict[str, Any] | None = None,
    sfx_preset: str | None = None,
    sfx_tracks: list[dict[str, Any]] | None = None,
    lead_in_ms: int = 0,
    tail_pad_ms: int = 0,
    master_gain_db: float = 0.0,
    master_limiter: bool = True,
    sfx_dir: Path | None = None,
    sfx_presets: dict[str, dict[str, Any]] | None = None,
    warnings_out: list[str] | None = None,
) -> Path:
    """Mix optional BGM & Foley SFX tracks with sidechain ducking and encode final WAV/MP3."""
    ffmpeg = find_ffmpeg()
    final_output.parent.mkdir(parents=True, exist_ok=True)
    ext = final_output.suffix.lower() or ".wav"

    # Collect valid background/foley tracks (missing SFX warns & skips instead of failing voice!)
    bg_inputs: list[dict[str, Any]] = []
    if isinstance(bgm_cfg, dict) and str(bgm_cfg.get("path") or "").strip():
        bgm_path = Path(str(bgm_cfg["path"]).strip())
        if not bgm_path.is_file():
            if bgm_cfg.get("optional"):
                if warnings_out is not None:
                    warnings_out.append(f"bgm skipped (file not found): {bgm_path.name}")
            else:
                raise FileNotFoundError(f"BGM file not found: {bgm_path}")
        else:
            bg_inputs.append(
                {
                    "path": bgm_path,
                    "loop": bool(bgm_cfg.get("loop", True)),
                    "gain_db": float(bgm_cfg.get("gain_db", -18.0)),
                    "gain_linear": None,
                    "tempo": float(bgm_cfg.get("tempo", 1.0)),
                    "pan": bgm_cfg.get("pan"),
                    "fade_in_ms": int(bgm_cfg.get("fade_in_ms", 400)),
                    "fade_out_ms": int(bgm_cfg.get("fade_out_ms", 800)),
                    "duck": bool(bgm_cfg.get("sidechain_duck", True)),
                }
            )

    eff_sfx_dir = Path(sfx_dir) if sfx_dir is not None else load_daemon_settings()["sfx_dir"]
    presets_map = sfx_presets if sfx_presets is not None else load_daemon_settings().get("sfx_presets", SFX_PRESETS)
    if sfx_preset and str(sfx_preset).strip().lower() not in ("", "none", "off"):
        pname = str(sfx_preset).strip().lower()
        if pname not in presets_map:
            raise ValueError(f"Unknown sfx_preset '{sfx_preset}'. Available: {', '.join(sorted(presets_map))}")
        for tr in presets_map[pname]["tracks"]:
            p = eff_sfx_dir / tr["file"]
            if p.is_file():
                bg_inputs.append(
                    {
                        "path": p,
                        "loop": True,
                        "gain_db": None,
                        "gain_linear": float(tr.get("gain", 0.3)),
                        "tempo": float(tr.get("tempo", 1.0)),
                        "pan": tr.get("pan"),
                        "fade_in_ms": 0,
                        "fade_out_ms": 0,
                        "duck": True,
                    }
                )
            elif warnings_out is not None:
                warnings_out.append(f"sfx_preset '{pname}' track skipped (missing): {tr['file']}")

    for tr in sfx_tracks or []:
        if not isinstance(tr, dict):
            continue
        raw_p = str(tr.get("path") or tr.get("file") or "").strip()
        if not raw_p:
            continue
        p = Path(raw_p)
        if not p.is_absolute():
            eff_sfx_dir_2 = Path(sfx_dir) if sfx_dir is not None else load_daemon_settings()["sfx_dir"]
            p = eff_sfx_dir_2 / p
        if not p.is_file():
            if warnings_out is not None:
                warnings_out.append(f"sfx_track skipped (missing): {raw_p}")
            continue
        bg_inputs.append(
            {
                "path": p,
                "loop": bool(tr.get("loop", True)),
                "gain_db": float(tr["gain_db"]) if tr.get("gain_db") is not None else None,
                "gain_linear": float(tr["gain"]) if tr.get("gain") is not None else (None if tr.get("gain_db") is not None else 0.35),
                "tempo": float(tr.get("tempo", 1.0)),
                "pan": tr.get("pan"),
                "fade_in_ms": int(tr.get("fade_in_ms", 0)),
                "fade_out_ms": int(tr.get("fade_out_ms", 0)),
                "duck": bool(tr.get("sidechain_duck", True)),
            }
        )

    need_processing = bool(bg_inputs) or lead_in_ms > 0 or tail_pad_ms > 0 or abs(master_gain_db) > 0.05 or ext != ".wav"
    if not need_processing:
        if voice_wav.resolve() != final_output.resolve():
            shutil.copy2(voice_wav, final_output)
        return final_output

    v_stats = analyze_audio(voice_wav, detect_silence=False)
    total_dur = v_stats["duration_seconds"] + (max(0, lead_in_ms) + max(0, tail_pad_ms)) / 1000.0
    cl = "stereo" if channels == 2 else "mono"

    cmd = [ffmpeg, "-y", "-v", "error", "-i", str(voice_wav)]
    for bg in bg_inputs:
        if bg["loop"]:
            cmd.extend(["-stream_loop", "-1"])
        cmd.extend(["-i", str(bg["path"])])

    fc: list[str] = []
    v_chain = [f"aformat=sample_rates={sample_rate}:channel_layouts={cl}"]
    if lead_in_ms > 0:
        delay_spec = f"{lead_in_ms}|{lead_in_ms}" if channels == 2 else str(lead_in_ms)
        v_chain.append(f"adelay={delay_spec}")
    if tail_pad_ms > 0:
        v_chain.append(f"apad=pad_dur={tail_pad_ms / 1000.0:.3f}")
    if abs(master_gain_db) > 0.05:
        v_chain.append(f"volume={master_gain_db:.2f}dB")
    fc.append(f"[0:a]{','.join(v_chain)}[v]")

    if bg_inputs:
        duck_labels: list[str] = []
        noduck_labels: list[str] = []
        for idx, bg in enumerate(bg_inputs):
            in_i = idx + 1
            ch = [f"aformat=sample_rates={sample_rate}:channel_layouts={cl}", "highpass=f=60"]
            if bg["tempo"] and abs(bg["tempo"] - 1.0) > 0.01:
                ch.extend(_atempo_chain(bg["tempo"]))
            if bg["pan"] and channels == 2:
                ch.append(f"pan=stereo|{bg['pan']}")
            if bg["gain_db"] is not None:
                ch.append(f"volume={bg['gain_db']:.2f}dB")
            elif bg["gain_linear"] is not None:
                ch.append(f"volume={bg['gain_linear']:.4f}")
            if bg["fade_in_ms"] > 0:
                ch.append(f"afade=t=in:st=0:d={bg['fade_in_ms'] / 1000.0:.3f}")
            if bg["fade_out_ms"] > 0 and total_dur > 0.2:
                d_out = min(total_dur * 0.4, bg["fade_out_ms"] / 1000.0)
                ch.append(f"afade=t=out:st={max(0.0, total_dur - d_out):.3f}:d={d_out:.3f}")
            lbl = f"[bg{idx}]"
            fc.append(f"[{in_i}:a]{','.join(ch)}{lbl}")
            if bg["duck"]:
                duck_labels.append(lbl)
            else:
                noduck_labels.append(lbl)

        mix_inputs: list[str] = []
        if duck_labels:
            fc.append("[v]asplit=2[v_main][v_sc]")
            if len(duck_labels) > 1:
                fc.append(f"{''.join(duck_labels)}amix=inputs={len(duck_labels)}:duration=longest:normalize=0[bg_d_raw]")
            else:
                fc.append(f"{duck_labels[0]}anull[bg_d_raw]")
            fc.append("[bg_d_raw][v_sc]sidechaincompress=threshold=0.04:ratio=2.8:attack=25:release=220[bg_duck]")
            mix_inputs.extend(["[v_main]", "[bg_duck]"])
        else:
            mix_inputs.append("[v]")
        mix_inputs.extend(noduck_labels)

        lim = ",alimiter=limit=0.94" if master_limiter else ""
        fc.append(
            f"{''.join(mix_inputs)}amix=inputs={len(mix_inputs)}:duration=first:dropout_transition=1.5:normalize=0{lim}[out]"
        )
    else:
        lim = "alimiter=limit=0.95" if master_limiter else "anull"
        fc.append(f"[v]{lim}[out]")

    tmp_final = final_output.with_name(f".tmp_{final_output.name}")
    fc_text = ";\n".join(fc)
    filter_script_path: Path | None = None
    if len(fc_text) > 1200:
        filter_script_path = final_output.with_name(f".tmp_{final_output.stem}_filter.txt")
        filter_script_path.write_text(fc_text, encoding="utf-8")
        cmd.extend(["-filter_complex_script", str(filter_script_path)])
    else:
        cmd.extend(["-filter_complex", ";".join(fc)])
    cmd.extend(["-map", "[out]", "-ar", str(sample_rate), "-ac", str(channels)])
    if ext == ".mp3":
        cmd.extend(["-c:a", "libmp3lame", "-b:a", "192k"])
    else:
        cmd.extend(["-c:a", "pcm_s16le"])
    cmd.append(str(tmp_final))

    try:
        res = run_subprocess(cmd, timeout=240)
    finally:
        if filter_script_path is not None:
            filter_script_path.unlink(missing_ok=True)
    if res.returncode != 0 or not tmp_final.is_file():
        tmp_final.unlink(missing_ok=True)
        raise RuntimeError(f"ffmpeg master mix failed: {res.stderr.strip()}")
    os.replace(tmp_final, final_output)
    return final_output


def prep_se_stem(
    src_path: Path,
    out_wav: Path,
    spec: dict[str, Any],
    *,
    sample_rate: int = 44100,
) -> dict[str, Any]:
    """Prepare a reusable mono SE stem (band-limited, peak-tamed, leveled to target_mean_db)."""
    ffmpeg = find_ffmpeg()
    out_wav.parent.mkdir(parents=True, exist_ok=True)
    role = str(spec.get("role") or "breath").strip().lower()
    hp = int(spec.get("highpass_hz", 180 if role == "wet" else 120))
    lp = int(spec.get("lowpass_hz", 2800 if role == "wet" else 7200))
    tame_limit = spec.get("tame_limit")
    max_sec = spec.get("max_sec")
    target_mean_db = spec.get("target_mean_db")
    explicit_gain_db = spec.get("gain_db")

    # Pass 1: band-limit + optional trim + optional peak tamer
    stage1 = out_wav.with_name(f".tmp_s1_{out_wav.name}")
    f1 = [f"highpass=f={hp}", f"lowpass=f={lp}"]
    if tame_limit is not None and float(tame_limit) > 0:
        f1.append(f"alimiter=limit={float(tame_limit):.3f}:attack=2:release=40:level=disabled")
    cmd1 = [ffmpeg, "-y", "-v", "error", "-i", str(src_path)]
    if max_sec is not None and float(max_sec) > 0:
        cmd1.extend(["-t", f"{float(max_sec):.3f}"])
    cmd1.extend(["-af", ",".join(f1), "-ar", str(sample_rate), "-ac", "1", "-c:a", "pcm_s16le", str(stage1)])
    res1 = run_subprocess(cmd1, timeout=120)
    if res1.returncode != 0 or not stage1.is_file():
        stage1.unlink(missing_ok=True)
        raise RuntimeError(f"Failed prepping SE stem {src_path.name}: {res1.stderr.strip()}")

    try:
        s1_stats = analyze_audio(stage1, detect_silence=False)
        gain_to_apply = 0.0
        if explicit_gain_db is not None:
            gain_to_apply = float(explicit_gain_db)
        else:
            tgt = float(target_mean_db) if target_mean_db is not None else (-42.5 if role == "wet" else -41.5)
            gain_to_apply = max(-24.0, min(12.0, tgt - float(s1_stats["mean_volume_db"])))

        tmp_final = out_wav.with_name(f".tmp_{out_wav.name}")
        if abs(gain_to_apply) > 0.1:
            res2 = run_subprocess(
                [
                    ffmpeg,
                    "-y",
                    "-v",
                    "error",
                    "-i",
                    str(stage1),
                    "-af",
                    f"volume={gain_to_apply:.2f}dB",
                    "-ar",
                    str(sample_rate),
                    "-ac",
                    "1",
                    "-c:a",
                    "pcm_s16le",
                    str(tmp_final),
                ],
                timeout=120,
            )
            if res2.returncode != 0 or not tmp_final.is_file():
                tmp_final.unlink(missing_ok=True)
                raise RuntimeError(f"Failed leveling SE stem {src_path.name}: {res2.stderr.strip()}")
            os.replace(tmp_final, out_wav)
        else:
            os.replace(stage1, out_wav)
    finally:
        stage1.unlink(missing_ok=True)

    final_stats = analyze_audio(out_wav, detect_silence=False)
    return {
        "path": out_wav,
        "role": role,
        "duration_seconds": final_stats["duration_seconds"],
        "mean_volume_db": final_stats["mean_volume_db"],
        "max_volume_db": final_stats["max_volume_db"],
    }


def mix_binaural_timeline(
    dialogue_items: list[dict[str, Any]],
    se_stems_prepped: dict[str, dict[str, Any]],
    final_output: Path,
    *,
    work_dir: Path,
    sample_rate: int = 44100,
    lead_in_ms: int = 250,
    tail_pad_ms: int = 600,
    pan_profile: str = "binaural_360",
    se_cocoon: dict[str, Any] | None = None,
    master_gain_db: float = 0.0,
    master_limiter_limit: float = 0.92,
    warnings_out: list[str] | None = None,
) -> dict[str, Any]:
    """Assemble non-overlapping 360-degree binaural dialogue + opposite-ear SE cocoon via -filter_complex_script."""
    ffmpeg = find_ffmpeg()
    work_dir.mkdir(parents=True, exist_ok=True)
    final_output.parent.mkdir(parents=True, exist_ok=True)

    # 1. Build strict non-overlapping timeline
    cursor = max(0.0, lead_in_ms / 1000.0)
    timeline: list[dict[str, Any]] = []
    for item in dialogue_items:
        dur = float(item["duration_seconds"])
        gap_s = max(0.0, int(item.get("gap_after_ms", 250)) / 1000.0)
        start = round(cursor, 3)
        end = round(cursor + dur, 3)
        pan_spec = parse_pan_spec(item.get("pan") or "C", pan_profile=pan_profile)
        assert pan_spec is not None
        pan_flt = _pan_filters(pan_spec, dur)[0]
        timeline.append(
            {
                "idx": item["idx"],
                "role": item["role"],
                "file": Path(item["file"]),
                "start": start,
                "end": end,
                "dur": dur,
                "pos": pan_spec.get("pos", "c"),
                "pan_expr": pan_flt,
                "se_layers": item.get("se_layers") if isinstance(item.get("se_layers"), list) else None,
            }
        )
        cursor = end + gap_s
    total_dur = round(cursor + max(0.2, tail_pad_ms / 1000.0), 3)

    # 2. Resolve SE placement events (explicit per-segment se_layers OR auto_opposite cocoon)
    cocoon_cfg = se_cocoon if isinstance(se_cocoon, dict) else {}
    cocoon_mode = str(cocoon_cfg.get("mode") or ("auto_opposite" if cocoon_cfg else "none")).strip().lower()
    breath_stem_names = [
        str(n) for n in (cocoon_cfg.get("breath_stems") or [k for k, v in se_stems_prepped.items() if v.get("role") != "wet"])
        if str(n) in se_stems_prepped
    ]
    wet_stem_name = str(cocoon_cfg.get("wet_stem") or "").strip()
    if not wet_stem_name:
        for k, v in se_stems_prepped.items():
            if v.get("role") == "wet":
                wet_stem_name = k
                break
    if wet_stem_name not in se_stems_prepped:
        wet_stem_name = ""

    layers_per_turn = max(1, min(3, int(cocoon_cfg.get("layers_per_turn", 2) or 2)))
    include_wet_on = {str(p).strip().lower() for p in (cocoon_cfg.get("include_wet_on") or [])}
    default_breath_gain = float(cocoon_cfg.get("breath_gain_db", -1.0))
    default_wet_gain = float(cocoon_cfg.get("wet_gain_db", -1.5))
    default_fade_in = float(cocoon_cfg.get("fade_in_sec", 1.0))
    default_fade_out = float(cocoon_cfg.get("fade_out_sec", 1.2))

    stem_cursors: dict[str, float] = {k: 0.0 for k in se_stems_prepped}
    se_events: list[dict[str, Any]] = []

    for turn_i, tr in enumerate(timeline):
        if tr["se_layers"] is not None:
            for layer_i, lyr in enumerate(tr["se_layers"]):
                if not isinstance(lyr, dict):
                    continue
                sname = str(lyr.get("stem") or "").strip()
                if sname not in se_stems_prepped:
                    if warnings_out is not None:
                        warnings_out.append(f"seg_{tr['idx']}: se_layer stem '{sname}' not found, skipped")
                    continue
                stem_dur = max(0.2, float(se_stems_prepped[sname]["duration_seconds"]))
                off_s = max(0.0, float(lyr.get("offset_sec", 1.0)))
                avail_turn = max(0.2, tr["dur"] - off_s)
                req_dur = float(lyr.get("duration", lyr.get("dur", avail_turn)))
                ev_dur = max(0.2, min(req_dur, avail_turn, stem_dur))
                t_st = float(lyr.get("trim_start", 0.0))
                if t_st + ev_dur > stem_dur:
                    t_st = max(0.0, stem_dur - ev_dur)
                l_pan = parse_pan_spec(lyr.get("pan") or "L", pan_profile=pan_profile)
                se_events.append(
                    {
                        "stem": sname,
                        "trim_start": round(t_st, 3),
                        "dur": round(ev_dur, 3),
                        "dst_start": round(tr["start"] + off_s, 3),
                        "pan_expr": _pan_filters(l_pan, ev_dur)[0],
                        "gain_db": float(lyr.get("gain_db", default_breath_gain)),
                        "fade_in": float(lyr.get("fade_in_sec", default_fade_in)),
                        "fade_out": float(lyr.get("fade_out_sec", default_fade_out)),
                        "tag": f"se_s{tr['idx']}_{layer_i}",
                    }
                )
        elif cocoon_mode == "auto_opposite" and (breath_stem_names or wet_stem_name):
            opp_positions = OPPOSITE_EAR_MAP.get(tr["pos"], ["l", "r"])
            for li in range(min(layers_per_turn, len(opp_positions), len(breath_stem_names))):
                sname = breath_stem_names[(turn_i + li) % len(breath_stem_names)]
                stem_dur = max(0.2, float(se_stems_prepped[sname]["duration_seconds"]))
                off_s = min(tr["dur"] * 0.25, 0.8 + 0.5 * li)
                ev_dur = max(0.2, min(tr["dur"] - off_s - 0.15, stem_dur))
                if ev_dur < 0.25:
                    continue
                cur_t = stem_cursors[sname]
                if cur_t + ev_dur > stem_dur:
                    cur_t = 0.0
                stem_cursors[sname] = round((cur_t + ev_dur * 0.7) % max(0.5, stem_dur), 3)
                opp_pan = parse_pan_spec(opp_positions[li], pan_profile=pan_profile)
                se_events.append(
                    {
                        "stem": sname,
                        "trim_start": round(cur_t, 3),
                        "dur": round(ev_dur, 3),
                        "dst_start": round(tr["start"] + off_s, 3),
                        "pan_expr": _pan_filters(opp_pan, ev_dur)[0],
                        "gain_db": default_breath_gain - (0.5 * li),
                        "fade_in": default_fade_in,
                        "fade_out": default_fade_out,
                        "tag": f"se_s{tr['idx']}_b{li}",
                    }
                )
            if wet_stem_name and (not include_wet_on or tr["pos"] in include_wet_on):
                stem_dur = max(0.2, float(se_stems_prepped[wet_stem_name]["duration_seconds"]))
                off_s = min(tr["dur"] * 0.3, 1.5)
                ev_dur = max(0.2, min(tr["dur"] - off_s - 0.2, stem_dur, 12.0))
                if ev_dur >= 0.25:
                    cur_t = stem_cursors[wet_stem_name]
                    if cur_t + ev_dur > stem_dur:
                        cur_t = 0.0
                    stem_cursors[wet_stem_name] = round((cur_t + ev_dur * 0.6) % max(0.5, stem_dur), 3)
                    w_pan = parse_pan_spec(tr["pos"], pan_profile=pan_profile)
                    se_events.append(
                        {
                            "stem": wet_stem_name,
                            "trim_start": round(cur_t, 3),
                            "dur": round(ev_dur, 3),
                            "dst_start": round(tr["start"] + off_s, 3),
                            "pan_expr": _pan_filters(w_pan, ev_dur)[0],
                            "gain_db": default_wet_gain,
                            "fade_in": default_fade_in,
                            "fade_out": default_fade_out,
                            "tag": f"se_s{tr['idx']}_wet",
                        }
                    )

    # 3. Build FFmpeg inputs & filter_complex_script
    inputs: list[str] = []
    fc_lines: list[str] = []
    mix_labels: list[str] = []

    for idx, tr in enumerate(timeline):
        inputs.extend(["-i", str(tr["file"])])
        delay_ms = int(round(tr["start"] * 1000))
        lbl = f"dlg{idx}"
        fc_lines.append(f"[{idx}:a]{tr['pan_expr']},adelay={delay_ms}|{delay_ms}[{lbl}]")
        mix_labels.append(f"[{lbl}]")

    used_stems = sorted({ev["stem"] for ev in se_events})
    stem_input_idx: dict[str, int] = {}
    stem_counts: dict[str, int] = {sn: sum(1 for ev in se_events if ev["stem"] == sn) for sn in used_stems}
    stem_pad_cur: dict[str, int] = {sn: 0 for sn in used_stems}

    for sn in used_stems:
        in_i = len(timeline) + len(stem_input_idx)
        stem_input_idx[sn] = in_i
        inputs.extend(["-i", str(se_stems_prepped[sn]["path"])])
        cnt = stem_counts[sn]
        if cnt > 1:
            pads = "".join(f"[st_{in_i}_{k}]" for k in range(cnt))
            fc_lines.append(f"[{in_i}:a]asplit={cnt}{pads}")

    for ev in se_events:
        sn = ev["stem"]
        in_i = stem_input_idx[sn]
        if stem_counts[sn] > 1:
            pad_idx = stem_pad_cur[sn]
            stem_pad_cur[sn] += 1
            src_pad = f"[st_{in_i}_{pad_idx}]"
        else:
            src_pad = f"[{in_i}:a]"
        delay_ms = int(round(ev["dst_start"] * 1000))
        fi = min(ev["fade_in"], ev["dur"] * 0.4)
        fo = min(ev["fade_out"], ev["dur"] * 0.4)
        fo_st = max(0.05, round(ev["dur"] - fo, 3))
        fc_lines.append(
            f"{src_pad}atrim=start={ev['trim_start']:.3f}:duration={ev['dur']:.3f},asetpts=PTS-STARTPTS,"
            f"volume={ev['gain_db']:.2f}dB,afade=t=in:st=0:d={fi:.3f},afade=t=out:st={fo_st:.3f}:d={fo:.3f},"
            f"{ev['pan_expr']},adelay={delay_ms}|{delay_ms}[{ev['tag']}]"
        )
        mix_labels.append(f"[{ev['tag']}]")

    master_tail = []
    if abs(master_gain_db) > 0.05:
        master_tail.append(f"volume={master_gain_db:.2f}dB")
    master_tail.append(f"alimiter=limit={master_limiter_limit:.3f}:attack=5:release=50")
    fade_d = min(1.0, total_dur * 0.25)
    fade_st = max(0.0, round(total_dur - fade_d - 0.1, 3))
    master_tail.append(f"afade=t=out:st={fade_st:.3f}:d={fade_d:.3f}")

    if len(mix_labels) == 1:
        fc_lines.append(f"{mix_labels[0]}{','.join(master_tail)}[out]")
    else:
        fc_lines.append(
            f"{''.join(mix_labels)}amix=inputs={len(mix_labels)}:duration=longest:dropout_transition=0:normalize=0,"
            f"{','.join(master_tail)}[out]"
        )

    filter_script = work_dir / "mix_filter.txt"
    filter_script.write_text(";\n".join(fc_lines) + "\n", encoding="utf-8")

    ext = final_output.suffix.lower() or ".wav"
    tmp_final = final_output.with_name(f".tmp_{final_output.name}")
    cmd = [
        ffmpeg,
        "-y",
        "-hide_banner",
        "-loglevel",
        "error",
        *inputs,
        "-filter_complex_script",
        str(filter_script),
        "-map",
        "[out]",
        "-ar",
        str(sample_rate),
        "-ac",
        "2",
    ]
    if ext == ".mp3":
        cmd.extend(["-c:a", "libmp3lame", "-b:a", "192k"])
    else:
        cmd.extend(["-c:a", "pcm_s16le"])
    cmd.append(str(tmp_final))

    res = run_subprocess(cmd, timeout=300)
    if res.returncode != 0 or not tmp_final.is_file():
        tmp_final.unlink(missing_ok=True)
        raise RuntimeError(f"ffmpeg binaural timeline mix failed: {res.stderr.strip()}")
    os.replace(tmp_final, final_output)

    return {
        "filter_script": str(filter_script),
        "total_duration_seconds": total_dur,
        "timeline": [
            {"idx": t["idx"], "role": t["role"], "pos": t["pos"], "start": t["start"], "end": t["end"], "dur": t["dur"]}
            for t in timeline
        ],
        "se_event_count": len(se_events),
    }


def normalize_notify_config(raw_notify: Any, default_notify: dict[str, Any] | None = None) -> dict[str, Any] | None:
    """Normalize per-job or default notification config."""
    if raw_notify is False:
        return None
    base = dict(default_notify) if isinstance(default_notify, dict) else {}
    if raw_notify is None:
        merged = base
    elif isinstance(raw_notify, str):
        s = raw_notify.strip()
        if not s:
            return None
        merged = {**base, "conversation_id": s} if ANTIGRAVITY_UUID_RE.match(s) else {**base, "webhook_url": s}
    elif isinstance(raw_notify, dict):
        if raw_notify.get("enabled") is False:
            return None
        merged = {**base, **raw_notify}
    else:
        raise ValueError(f"Invalid notify config type: {type(raw_notify).__name__}")

    conv_id = str(merged.get("conversation_id") or merged.get("session") or "").strip()
    webhook_url = str(merged.get("webhook_url") or "").strip()
    if not conv_id and not webhook_url:
        return None
    if conv_id and not ANTIGRAVITY_UUID_RE.match(conv_id):
        raise ValueError(f"Invalid notify.conversation_id UUID: '{conv_id}'")
    raw_events = merged.get("events")
    if isinstance(raw_events, list) and raw_events:
        events = [str(e).strip().lower() for e in raw_events if str(e).strip()]
    else:
        events = ["ready_for_qc", "done", "failed"]
    return {
        "conversation_id": conv_id or None,
        "webhook_url": webhook_url or None,
        "events": events,
        "coalesce_ms": max(0, int(merged.get("coalesce_ms", 800))),
        "busy_retry_sec": max(0.2, float(merged.get("busy_retry_sec", 1.5))),
        "max_retries": max(1, int(merged.get("max_retries", 6))),
        "label": str(merged.get("label") or "").strip() or None,
        "title": str(merged.get("title") or "").strip() or None,
        "skip_quota_guard": bool(merged.get("skip_quota_guard", False)),
        "forbid_flash": bool(merged.get("forbid_flash", False)),
    }


def format_notify_batch_message(items: list[dict[str, Any]]) -> str:
    """Format concise, actionable push notification text for 1 or N coalesced TTS jobs."""
    if len(items) == 1:
        it = items[0]
        parts = [f"[TTS队列通知] job={it.get('job_id')} 状态={it.get('event')}"]
        if it.get("label"):
            parts.append(f"标签={it['label']}")
        if it.get("duration_seconds") is not None:
            parts.append(f"时长={it['duration_seconds']}s")
        if it.get("total_cost_usd") is not None:
            parts.append(f"费用=${it['total_cost_usd']}")
        if it.get("output_audio"):
            parts.append(f"成品={it['output_audio']}")
        elif it.get("output_audios"):
            parts.append(f"成品数={len(it['output_audios'])}")
        if it.get("result_file"):
            parts.append(f"回执={it['result_file']}")
        warns = it.get("qc_warnings") or []
        if warns:
            parts.append(f"告警={len(warns)}条")
        if it.get("error"):
            parts.append(f"错误={str(it['error'])[:180]}")
        hint = "请用 read_file 试听后 approve 或 retry。" if it.get("event") == "ready_for_qc" else "请查看回执并按需继续处理。"
        return " | ".join(parts) + f"\n{hint}"

    lines = [f"[TTS队列通知 共{len(items)}条]"]
    for i, it in enumerate(items, start=1):
        seg = f"{i}. job={it.get('job_id')} 状态={it.get('event')}"
        if it.get("duration_seconds") is not None:
            seg += f" 时长={it['duration_seconds']}s"
        if it.get("output_audio"):
            seg += f" 成品={it['output_audio']}"
        if it.get("result_file"):
            seg += f" 回执={it['result_file']}"
        if it.get("error"):
            seg += f" 错误={str(it['error'])[:120]}"
        lines.append(seg)
    return "\n".join(lines)


class NotifyOutboxWorker:
    """Non-blocking persisted notification outbox with coalescing, busy deferral, dedup, and 0%/503 circuit breaker."""

    def __init__(
        self,
        runtime_dir: Path,
        *,
        wake_notify_script: Path,
        node_exe: Path,
        logger: RotatingLogger,
        notify_sender: Callable[[str, str, list[dict[str, Any]], dict[str, Any]], dict[str, Any]] | None = None,
        now_ms_fn: Callable[[], int] | None = None,
    ) -> None:
        self.runtime_dir = Path(runtime_dir)
        self.outbox_dir = self.runtime_dir / "notify_outbox"
        self.failed_dir = self.runtime_dir / "notify_failed"
        self.sent_ids_path = self.runtime_dir / "notify_sent_ids.json"
        self.wake_notify_script = Path(wake_notify_script)
        self.node_exe = Path(node_exe)
        self.logger = logger
        self._notify_sender = notify_sender
        self._now_ms = now_ms_fn or (lambda: int(time.time() * 1000))
        self._wake_event = threading.Event()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._circuit_open_until: dict[str, int] = {}
        self._sent_keys: list[str] = []
        self._sent_set: set[str] = set()
        self._lock = threading.Lock()

    def ensure_dirs(self) -> None:
        self.outbox_dir.mkdir(parents=True, exist_ok=True)
        self.failed_dir.mkdir(parents=True, exist_ok=True)
        if not self._sent_keys and self.sent_ids_path.is_file():
            try:
                loaded = json.loads(self.sent_ids_path.read_text(encoding="utf-8"))
                if isinstance(loaded, list):
                    self._sent_keys = [str(x) for x in loaded[-500:]]
                    self._sent_set = set(self._sent_keys)
            except Exception:
                pass

    def _mark_sent(self, dedup_keys: list[str]) -> None:
        for k in dedup_keys:
            if k and k not in self._sent_set:
                self._sent_keys.append(k)
                self._sent_set.add(k)
        if len(self._sent_keys) > 500:
            self._sent_keys = self._sent_keys[-500:]
            self._sent_set = set(self._sent_keys)
        atomic_write_json(self.sent_ids_path, self._sent_keys)

    def enqueue(self, notify_cfg: dict[str, Any], payload: dict[str, Any]) -> list[Path]:
        """Persist 1 outbox item per configured target (antigravity conversation and/or webhook)."""
        self.ensure_dirs()
        event = str(payload.get("event") or "").strip().lower()
        if event not in (notify_cfg.get("events") or []):
            return []

        now_ms = self._now_ms()
        created_paths: list[Path] = []
        targets: list[tuple[str, str]] = []
        if notify_cfg.get("conversation_id"):
            targets.append(("antigravity", f"ag:{notify_cfg['conversation_id']}"))
        if notify_cfg.get("webhook_url"):
            targets.append(("webhook", f"wh:{notify_cfg['webhook_url']}"))

        with self._lock:
            for ttype, tkey in targets:
                dedup_raw = f"{tkey}|{payload.get('job_id')}|{event}|{payload.get('completed_at') or payload.get('failed_at') or ''}"
                dedup_key = hashlib.sha256(dedup_raw.encode("utf-8")).hexdigest()[:24]
                if dedup_key in self._sent_set:
                    self.logger.log("INFO", "notify:dedup_skipped", {"job_id": payload.get("job_id"), "event": event, "target": tkey})
                    continue
                item_id = f"{now_ms}_{safe_job_id(str(payload.get('job_id') or 'job'))}_{dedup_key[:8]}"
                item = {
                    **payload,
                    "id": item_id,
                    "dedup_key": dedup_key,
                    "target_type": ttype,
                    "target_key": tkey,
                    "conversation_id": notify_cfg.get("conversation_id") if ttype == "antigravity" else None,
                    "webhook_url": notify_cfg.get("webhook_url") if ttype == "webhook" else None,
                    "label": notify_cfg.get("label"),
                    "title": notify_cfg.get("title"),
                    "coalesce_ms": int(notify_cfg.get("coalesce_ms", 800)),
                    "busy_retry_sec": float(notify_cfg.get("busy_retry_sec", 1.5)),
                    "max_retries": int(notify_cfg.get("max_retries", 6)),
                    "skip_quota_guard": bool(notify_cfg.get("skip_quota_guard", False)),
                    "forbid_flash": bool(notify_cfg.get("forbid_flash", False)),
                    "created_at_ms": now_ms,
                    "next_attempt_at_ms": now_ms,
                    "attempts": 0,
                    "busy_deferrals": 0,
                }
                dest = self.outbox_dir / f"{item_id}.json"
                atomic_write_json(dest, item)
                created_paths.append(dest)
                self.logger.log("INFO", "notify:enqueued", {"job_id": payload.get("job_id"), "event": event, "target": tkey})

        if created_paths:
            self._wake_event.set()
        return created_paths

    def _deliver_antigravity(self, conv_id: str, message: str, items: list[dict[str, Any]]) -> dict[str, Any]:
        if not self.wake_notify_script.is_file():
            return {"ok": False, "deferred": False, "reason": f"wake_notify_script_missing:{self.wake_notify_script}"}
        node_bin = str(self.node_exe) if self.node_exe.is_file() else (shutil.which("node") or "node")
        fd, tmp_txt = tempfile.mkstemp(prefix=".tts_notify_", suffix=".txt", dir=str(self.runtime_dir))
        os.close(fd)
        tmp_path = Path(tmp_txt)
        try:
            tmp_path.write_text(message, encoding="utf-8")
            cmd = [node_bin]
            if self.node_exe.is_file():
                cmd.append("--disable-warning=ExperimentalWarning")
            cmd.extend([str(self.wake_notify_script), "--session", conv_id, "--text-file", str(tmp_path)])
            custom_title = next((str(it.get("title")).strip() for it in items if str(it.get("title") or "").strip()), "")
            cmd.extend(["--title", custom_title or "TTS 队列通知"])
            if any(bool(it.get("skip_quota_guard")) for it in items):
                cmd.append("--skip-quota-guard")
            if any(bool(it.get("forbid_flash")) for it in items):
                cmd.append("--forbid-flash")
            proc = run_subprocess(cmd, timeout=25)
            parsed: dict[str, Any] = {}
            if (proc.stdout or "").strip():
                try:
                    parsed = json.loads(proc.stdout.strip())
                except json.JSONDecodeError:
                    parsed = {"raw_stdout": proc.stdout.strip()[:300]}
            parsed.setdefault("exit_code", proc.returncode)
            if proc.returncode == 0 and parsed.get("ok") is not False:
                parsed["ok"] = True
                return parsed
            if proc.returncode == 10:
                return {"ok": False, "deferred": True, "busy": True, "reason": parsed.get("reason") or "session_busy", **parsed}
            if proc.returncode == 11:
                return {"ok": False, "deferred": True, "quota_blocked": True, "reason": parsed.get("reason") or "quota_exhausted", **parsed}
            if proc.returncode == 12:
                return {"ok": False, "deferred": True, "transient": True, "reason": parsed.get("reason") or "ls_unavailable", **parsed}
            return {
                "ok": False,
                "deferred": False,
                "reason": parsed.get("reason") or proc.stderr.strip() or f"exit_{proc.returncode}",
                **parsed,
            }
        finally:
            tmp_path.unlink(missing_ok=True)

    def _deliver_webhook(self, url: str, message: str, items: list[dict[str, Any]]) -> dict[str, Any]:
        body = json.dumps({"text": message, "items": items, "sent_at": utc_now_iso()}, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                code = int(getattr(resp, "status", 200))
                if 200 <= code < 300:
                    return {"ok": True, "http_status": code}
                return {"ok": False, "deferred": code >= 500 or code == 429, "transient": True, "reason": f"http_{code}"}
        except urllib.error.HTTPError as exc:
            return {"ok": False, "deferred": exc.code >= 500 or exc.code == 429, "transient": True, "reason": f"http_{exc.code}"}
        except Exception as exc:
            return {"ok": False, "deferred": True, "transient": True, "reason": str(exc)}

    def flush_once(self, *, ignore_coalesce: bool = False) -> list[dict[str, Any]]:
        """Process ready outbox batches once. Returns per-target delivery outcomes."""
        self.ensure_dirs()
        now_ms = self._now_ms()
        outcomes: list[dict[str, Any]] = []

        with self._lock:
            files = sorted(
                [p for p in self.outbox_dir.glob("*.json") if p.is_file() and not p.name.startswith(".")],
                key=lambda p: p.name,
            )
            groups: dict[str, list[tuple[Path, dict[str, Any]]]] = {}
            for p in files:
                try:
                    data = json.loads(p.read_text(encoding="utf-8-sig"))
                    if not isinstance(data, dict):
                        p.unlink(missing_ok=True)
                        continue
                except Exception:
                    os.replace(p, self.failed_dir / p.name)
                    continue
                dk = str(data.get("dedup_key") or "")
                if dk and dk in self._sent_set:
                    p.unlink(missing_ok=True)
                    continue
                tkey = str(data.get("target_key") or "")
                groups.setdefault(tkey, []).append((p, data))

        for tkey, entries in groups.items():
            # Circuit breaker check (0% quota / 503 cooldown)
            open_until = self._circuit_open_until.get(tkey, 0)
            if now_ms < open_until:
                outcomes.append({"target": tkey, "action": "circuit_open", "until_ms": open_until})
                continue

            ready = [(p, d) for p, d in entries if int(d.get("next_attempt_at_ms", 0)) <= now_ms]
            if not ready:
                continue

            coalesce_ms = max(int(d.get("coalesce_ms", 800)) for _, d in ready)
            oldest_ms = min(int(d.get("created_at_ms", now_ms)) for _, d in ready)
            newest_ms = max(int(d.get("created_at_ms", now_ms)) for _, d in ready)
            if not ignore_coalesce and coalesce_ms > 0:
                if (now_ms - newest_ms) < coalesce_ms and (now_ms - oldest_ms) < min(3000, coalesce_ms * 3):
                    outcomes.append({"target": tkey, "action": "coalescing", "count": len(ready)})
                    continue

            items = [d for _, d in ready]
            message = format_notify_batch_message(items)
            ttype = str(items[0].get("target_type") or "antigravity")

            if self._notify_sender is not None:
                custom_title = next((str(it.get("title")).strip() for it in items if str(it.get("title") or "").strip()), "")
                res = self._notify_sender(ttype, tkey, items, {"message": message, "title": custom_title or "TTS 队列通知"})
            elif ttype == "antigravity":
                res = self._deliver_antigravity(str(items[0].get("conversation_id") or ""), message, items)
            else:
                res = self._deliver_webhook(str(items[0].get("webhook_url") or ""), message, items)

            if res.get("ok"):
                with self._lock:
                    self._mark_sent([str(d.get("dedup_key") or "") for d in items])
                    for p, _ in ready:
                        p.unlink(missing_ok=True)
                self.logger.log("INFO", "notify:delivered", {"target": tkey, "count": len(items), "jobs": [d.get("job_id") for d in items]})
                outcomes.append({"target": tkey, "action": "delivered", "count": len(items), "result": res})
                continue

            # Busy deferral (does NOT burn failure retries!)
            if res.get("busy"):
                retry_sec = max(0.2, float(items[0].get("busy_retry_sec", 1.5)))
                next_ms = now_ms + int(retry_sec * 1000)
                with self._lock:
                    for p, d in ready:
                        d["busy_deferrals"] = int(d.get("busy_deferrals", 0)) + 1
                        d["next_attempt_at_ms"] = next_ms
                        atomic_write_json(p, d)
                self.logger.log("INFO", "notify:deferred_busy", {"target": tkey, "count": len(items), "retry_sec": retry_sec})
                outcomes.append({"target": tkey, "action": "deferred_busy", "count": len(items), "retry_sec": retry_sec})
                continue

            # Quota / 503 circuit breaker
            if res.get("quota_blocked"):
                reset_at = int(res.get("resetAtMs") or 0)
                cooldown_ms = 60_000
                if reset_at > now_ms:
                    cooldown_ms = min(300_000, max(15_000, reset_at - now_ms))
                self._circuit_open_until[tkey] = now_ms + cooldown_ms
                with self._lock:
                    for p, d in ready:
                        d["next_attempt_at_ms"] = now_ms + cooldown_ms
                        d["last_error"] = res.get("reason")
                        atomic_write_json(p, d)
                self.logger.log("WARN", "notify:circuit_breaker_open", {"target": tkey, "reason": res.get("reason"), "cooldown_ms": cooldown_ms})
                outcomes.append({"target": tkey, "action": "circuit_breaker_open", "reason": res.get("reason"), "cooldown_ms": cooldown_ms})
                continue

            # Transient / hard error with bounded exponential backoff
            backoff_table = [2000, 5000, 15000, 30000, 60000, 60000]
            with self._lock:
                for p, d in ready:
                    attempts = int(d.get("attempts", 0)) + 1
                    max_r = int(d.get("max_retries", 6))
                    d["attempts"] = attempts
                    d["last_error"] = res.get("reason") or str(res)
                    if not res.get("deferred") or attempts >= max_r:
                        atomic_write_json(self.failed_dir / p.name, d)
                        p.unlink(missing_ok=True)
                        self.logger.log("ERROR", "notify:failed_permanent", {"target": tkey, "job_id": d.get("job_id"), "reason": d["last_error"]})
                    else:
                        delay_ms = backoff_table[min(attempts - 1, len(backoff_table) - 1)]
                        d["next_attempt_at_ms"] = now_ms + delay_ms
                        atomic_write_json(p, d)
                        self.logger.log("WARN", "notify:retry_scheduled", {"target": tkey, "job_id": d.get("job_id"), "attempt": attempts, "delay_ms": delay_ms})
            outcomes.append({"target": tkey, "action": "failed_or_retry", "count": len(items), "reason": res.get("reason")})

        return outcomes

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_loop, name="tts-notify-outbox", daemon=True)
        self._thread.start()

    def stop(self, timeout_sec: float = 3.0) -> None:
        self._stop_event.set()
        self._wake_event.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout_sec)
            self._thread = None

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self.flush_once(ignore_coalesce=False)
            except Exception as exc:
                self.logger.log("ERROR", "notify:loop_error", {"error": str(exc)})
            self._wake_event.wait(timeout=0.35)
            self._wake_event.clear()


class TTSQueueDaemon:
    def __init__(
        self,
        queue_root: Path | None = None,
        *,
        config_path: Path | None = None,
        output_root: Path | None = None,
        dispatch_main_dir: Path | None = None,
        dispatch_group_bot_dir: Path | None = None,
        qq_runtime_dir: Path | None = None,
        dispatch_ctl_path: Path | None = None,
        wake_notify_script: Path | None = None,
        default_notify: dict[str, Any] | None = None,
        notify_sender: Callable[[str, str, list[dict[str, Any]], dict[str, Any]], dict[str, Any]] | None = None,
        node_exe: Path | None = None,
        sfx_dir: Path | None = None,
        default_voice: str | None = None,
        default_key_name: str | None = None,
        voice_aliases: dict[str, dict[str, str]] | None = None,
        custom_voice_failover_pairs: dict[tuple[str, str], tuple[str, str]] | None = None,
        kanji_safe_fixes: dict[str, str] | None = None,
        kanji_high_risk_hints: dict[str, str] | None = None,
        sfx_presets: dict[str, dict[str, Any]] | None = None,
        poll_interval_sec: float = 0.3,
        tts_server: Any = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        cfg_settings = load_daemon_settings(config_path)
        self.config_path = config_path
        self.queue_root = Path(queue_root if queue_root is not None else cfg_settings["queue_root"])
        self.output_root = Path(output_root if output_root is not None else cfg_settings["output_root"])
        self.dispatch_main_dir = Path(dispatch_main_dir if dispatch_main_dir is not None else cfg_settings["dispatch_main_dir"])
        self.dispatch_group_bot_dir = Path(
            dispatch_group_bot_dir if dispatch_group_bot_dir is not None else cfg_settings["dispatch_group_bot_dir"]
        )
        self.qq_runtime_dir = Path(qq_runtime_dir if qq_runtime_dir is not None else cfg_settings["qq_runtime_dir"])
        self.dispatch_ctl_path = Path(dispatch_ctl_path if dispatch_ctl_path is not None else cfg_settings["dispatch_ctl_path"])
        self.wake_notify_script = Path(
            wake_notify_script if wake_notify_script is not None else cfg_settings["wake_notify_script"]
        )
        self.default_notify = (
            dict(default_notify) if default_notify is not None else dict(cfg_settings.get("default_notify") or {})
        )
        self.node_exe = Path(node_exe if node_exe is not None else cfg_settings["node_exe"])
        self.sfx_dir = Path(sfx_dir if sfx_dir is not None else cfg_settings["sfx_dir"])
        self.default_voice = str(default_voice if default_voice is not None else cfg_settings["default_voice"]).strip() or "Leda"
        self.default_key_name = default_key_name if default_key_name is not None else cfg_settings["default_key_name"]
        self.voice_aliases = (
            {str(k).lower(): dict(v) for k, v in voice_aliases.items()}
            if voice_aliases is not None
            else dict(cfg_settings["voice_aliases"])
        )
        self.custom_voice_failover_pairs = (
            dict(custom_voice_failover_pairs)
            if custom_voice_failover_pairs is not None
            else dict(cfg_settings["custom_voice_failover_pairs"])
        )
        self.kanji_safe_fixes = (
            dict(kanji_safe_fixes) if kanji_safe_fixes is not None else dict(cfg_settings["kanji_safe_fixes"])
        )
        self.kanji_high_risk_hints = (
            dict(kanji_high_risk_hints)
            if kanji_high_risk_hints is not None
            else dict(cfg_settings["kanji_high_risk_hints"])
        )
        self.sfx_presets = dict(sfx_presets) if sfx_presets is not None else dict(cfg_settings["sfx_presets"])
        self.poll_interval_sec = max(0.05, float(poll_interval_sec))
        self._sleep = sleep_fn
        self._server_override = tts_server
        self._stop_requested = False

        self.pending_dir = self.queue_root / "pending"
        self.processing_dir = self.queue_root / "processing"
        self.ready_dir = self.queue_root / "ready_for_qc"
        self.done_dir = self.queue_root / "done"
        self.failed_dir = self.queue_root / "failed"
        self.work_dir = self.queue_root / "work"
        self.runtime_dir = self.queue_root / "runtime"
        self.logger = RotatingLogger(self.runtime_dir / "daemon.log")
        self.notifier = NotifyOutboxWorker(
            self.runtime_dir,
            wake_notify_script=self.wake_notify_script,
            node_exe=self.node_exe,
            logger=self.logger,
            notify_sender=notify_sender,
        )

        self.stats: dict[str, Any] = {
            "pid": os.getpid(),
            "started_at": utc_now_iso(),
            "jobs_completed": 0,
            "jobs_staged_qc": 0,
            "jobs_failed": 0,
            "last_job_id": None,
            "last_job_status": None,
        }

    def ensure_dirs(self) -> None:
        for d in (
            self.pending_dir,
            self.processing_dir,
            self.ready_dir,
            self.done_dir,
            self.failed_dir,
            self.work_dir,
            self.runtime_dir,
            self.output_root,
        ):
            d.mkdir(parents=True, exist_ok=True)

    def _get_server(self) -> Any:
        if self._server_override is not None:
            return self._server_override
        import server as tts_srv  # noqa: PLC0415

        return tts_srv

    def write_status(self, state: str = "idle") -> None:
        payload = {
            **self.stats,
            "state": state,
            "queue_root": str(self.queue_root),
            "heartbeat_at": utc_now_iso(),
            "counts": {
                "pending": len(self._list_pending_files()),
                "processing": len(list(self.processing_dir.glob("*.json"))),
                "ready_for_qc": len([p for p in self.ready_dir.glob("*.json") if not p.name.endswith(".result.json")]),
                "done": len([p for p in self.done_dir.glob("*.json") if not p.name.endswith(".result.json")]),
                "failed": len([p for p in self.failed_dir.glob("*.json") if not p.name.endswith(".error.json")]),
            },
        }
        atomic_write_json(self.runtime_dir / "status.json", payload)

    def _list_pending_files(self) -> list[Path]:
        if not self.pending_dir.exists():
            return []
        files = [
            p
            for p in self.pending_dir.glob("*.json")
            if p.is_file() and not p.name.startswith((".", "_")) and not p.name.endswith(".tmp.json")
        ]
        files.sort(key=lambda p: (p.stat().st_mtime, p.name))
        return files

    def recover_orphaned_processing(self) -> int:
        """Recover any job files left in processing/ after an abrupt crash."""
        recovered = 0
        for p in sorted(self.processing_dir.glob("*.json")):
            if not p.is_file() or p.name.startswith("."):
                continue
            try:
                job = json.loads(p.read_text(encoding="utf-8-sig"))
                retries = int(job.get("_crash_recoveries", 0))
                if retries >= 2:
                    job_id = safe_job_id(job.get("job_id") or p.stem)
                    os.replace(p, self.failed_dir / f"{job_id}.json")
                    atomic_write_json(
                        self.failed_dir / f"{job_id}.error.json",
                        {
                            "ok": False,
                            "job_id": job_id,
                            "stage": "crash_recovery",
                            "error": "Job exceeded max crash recoveries (2) while in processing/.",
                            "failed_at": utc_now_iso(),
                        },
                    )
                    self.logger.log("ERROR", "recover:poison_moved_to_failed", {"job_id": job_id})
                else:
                    job["_crash_recoveries"] = retries + 1
                    atomic_write_json(self.pending_dir / p.name, job)
                    p.unlink(missing_ok=True)
                    recovered += 1
                    self.logger.log("WARN", "recover:requeued", {"file": p.name, "attempt": retries + 1})
            except Exception as exc:
                os.replace(p, self.failed_dir / p.name)
                self.logger.log("ERROR", "recover:corrupt_json", {"file": p.name, "error": str(exc)})
        return recovered

    def validate_job_schema(self, job: dict[str, Any]) -> tuple[list[str], list[str]]:
        """Offline schema and guardrail check. Returns (errors, warnings)."""
        errors: list[str] = []
        warnings: list[str] = []
        if not isinstance(job, dict):
            return ["Job payload must be a JSON object."], warnings

        action = str(job.get("action") or "synthesize").strip().lower()
        if action not in ("synthesize", "approve", "retry", "status", "usage", "list_voices"):
            errors.append(f"Unsupported action '{action}'.")
            return errors, warnings

        if action in ("status", "usage", "list_voices"):
            return errors, warnings

        if action == "approve":
            if not str(job.get("job_id") or "").strip():
                errors.append("action='approve' requires 'job_id'.")
            return errors, warnings

        if action == "retry":
            if not str(job.get("job_id") or "").strip():
                errors.append("action='retry' requires 'job_id'.")
            return errors, warnings

        mode = self._infer_mode(job)
        if mode not in ("single", "concat", "batch", "dialogue"):
            errors.append(f"Unsupported mode '{mode}'. Expected single|concat|batch|dialogue.")
            return errors, warnings

        if mode == "dialogue":
            speakers = job.get("speakers")
            turns = job.get("turns")
            if not isinstance(speakers, list) or len(speakers) < 2:
                errors.append("dialogue mode requires 'speakers' array with at least 2 speakers.")
            if not isinstance(turns, list) or len(turns) < 1:
                errors.append("dialogue mode requires non-empty 'turns' array.")
            model = str(job.get("model") or "gemini-3.8-flash-tts").lower()
            if "3.8" in model and job.get("text_normalization") is not None:
                errors.append("text_normalization must be omitted on gemini-3.8* models (causes HTTP 400).")
        else:
            segs = self._normalize_segments(job)
            if not segs:
                errors.append(f"mode='{mode}' requires at least one segment (or top-level 'text').")
            require_style = bool(job.get("require_style", not bool(job.get("allow_empty_style", False))))
            for s in segs:
                lbl = f"segment[{s['idx']}]"
                if not str(s.get("text") or "").strip():
                    errors.append(f"{lbl}: missing required non-empty 'text'.")
                if require_style and not str(s.get("style") or "").strip():
                    errors.append(
                        f"{lbl}: missing required English acoustic 'style' (set allow_empty_style=true only if intentional)."
                    )
                if "3.8" in str(s.get("model") or "").lower() and s.get("text_normalization") is not None:
                    errors.append(f"{lbl}: text_normalization must be omitted on gemini-3.8* models.")
                if s.get("pan") is not None:
                    try:
                        parse_pan_spec(s["pan"])
                    except ValueError as exc:
                        errors.append(f"{lbl}: {exc}")

        dispatch = job.get("dispatch")
        if dispatch is not None:
            if not isinstance(dispatch, dict):
                errors.append("'dispatch' must be a JSON object.")
            else:
                d_errs, d_warns = self._validate_dispatch_config(dispatch)
                errors.extend(d_errs)
                warnings.extend(d_warns)

        if "notify" in job and job.get("notify") is not None:
            try:
                normalize_notify_config(job.get("notify"), None)
            except ValueError as exc:
                errors.append(str(exc))

        return errors, warnings

    def _validate_dispatch_config(self, dispatch: dict[str, Any]) -> tuple[list[str], list[str]]:
        errors: list[str] = []
        warnings: list[str] = []
        q_name = str(dispatch.get("queue") or "main").strip().lower()
        actor = str(dispatch.get("actor") or "").strip()
        has_group = dispatch.get("group_id") is not None and str(dispatch.get("group_id")).strip() != ""
        has_user = dispatch.get("user_id") is not None and str(dispatch.get("user_id")).strip() != ""

        if has_group and has_user:
            errors.append("dispatch cannot specify both group_id and user_id.")
        if not has_group and not has_user:
            errors.append("dispatch requires either group_id or user_id.")
        if (q_name == "group_bot" or actor == "group_bot") and has_user:
            errors.append("group_bot is strictly forbidden from sending to private user_id.")
        if dispatch.get("ack_seqs") and not dispatch.get("allow_ack_seqs"):
            errors.append("Async TTS dispatch must not carry ack_seqs (pass allow_ack_seqs=true only if intentional).")
        send_as = str(dispatch.get("send_as") or "voice").strip().lower()
        if send_as not in ("voice", "upload_file", "both"):
            errors.append(f"Unsupported dispatch.send_as '{send_as}'. Expected voice|upload_file|both.")
        return errors, warnings

    def _infer_mode(self, job: dict[str, Any]) -> str:
        raw = str(job.get("mode") or "").strip().lower()
        if raw:
            return raw
        if job.get("speakers") and job.get("turns"):
            return "dialogue"
        segs = job.get("segments")
        if isinstance(segs, list) and len(segs) > 1:
            return "concat"
        return "single"

    def _normalize_segments(self, job: dict[str, Any]) -> list[dict[str, Any]]:
        defaults = job.get("defaults") if isinstance(job.get("defaults"), dict) else {}
        default_model = str(defaults.get("model") or job.get("model") or "gemini-3.8-flash-tts").strip()
        default_lang = str(defaults.get("language_code") or job.get("language_code") or "ja-JP").strip()
        default_voice = str(defaults.get("voice") or job.get("voice") or self.default_voice).strip()
        default_key = defaults.get("key_name") or job.get("key_name")
        default_style = str(defaults.get("style") or job.get("style") or "").strip()
        default_pitch = defaults.get("pitch_shift", job.get("pitch_shift", 1.0))
        default_gap = int((job.get("audio") or {}).get("gap_ms", job.get("gap_ms", 150)))

        raw_segs = job.get("segments")
        if not isinstance(raw_segs, list) or len(raw_segs) == 0:
            if str(job.get("text") or "").strip():
                raw_segs = [
                    {
                        "idx": 1,
                        "role": job.get("role") or "main",
                        "text": job.get("text"),
                        "style": default_style,
                        "voice": default_voice,
                        "key_name": default_key,
                        "model": default_model,
                        "language_code": default_lang,
                        "pitch_shift": default_pitch,
                        "gain_db": job.get("gain_db"),
                        "pan": job.get("pan"),
                        "speed": job.get("speed"),
                        "fade_in_ms": job.get("fade_in_ms", 0),
                        "fade_out_ms": job.get("fade_out_ms", 0),
                        "trim_silence": job.get("trim_silence", False),
                        "output_name": job.get("output_name"),
                    }
                ]
            else:
                return []

        out: list[dict[str, Any]] = []
        for i, item in enumerate(raw_segs, start=1):
            if not isinstance(item, dict):
                continue
            idx = int(item.get("idx") or i)
            voice_raw = item.get("voice") if item.get("voice") is not None else default_voice
            key_raw = item.get("key_name") if item.get("key_name") is not None else default_key
            resolved_voice, resolved_key, alias_label = resolve_voice_and_key(
                voice_raw,
                key_raw,
                default_voice=default_voice,
                default_key_name=str(default_key).strip() if default_key else self.default_key_name,
                voice_aliases=self.voice_aliases,
            )
            out.append(
                {
                    "idx": idx,
                    "role": str(item.get("role") or alias_label or resolved_voice),
                    "key_name": resolved_key,
                    "voice": resolved_voice,
                    "voice_requested": str(voice_raw or ""),
                    "model": str(item.get("model") or default_model).strip(),
                    "language_code": str(item.get("language_code") or default_lang).strip() or None,
                    "style": str(item.get("style") if item.get("style") is not None else default_style).strip(),
                    "text": str(item.get("text") or ""),
                    "pitch_shift": float(item.get("pitch_shift") if item.get("pitch_shift") is not None else default_pitch),
                    "text_normalization": item.get("text_normalization", job.get("text_normalization")),
                    "omit_voice": bool(item.get("omit_voice", False)),
                    "ignore_budget": bool(item.get("ignore_budget", job.get("ignore_budget", False))),
                    "gain_db": float(item["gain_db"]) if item.get("gain_db") is not None else None,
                    "normalize": item.get("normalize"),
                    "pan": item.get("pan"),
                    "speed": float(item["speed"]) if item.get("speed") is not None else None,
                    "fade_in_ms": int(item.get("fade_in_ms", 0) or 0),
                    "fade_out_ms": int(item.get("fade_out_ms", 0) or 0),
                    "trim_silence": item.get("trim_silence", (job.get("audio") or {}).get("trim_silence", False)),
                    "gap_after_ms": int(item["gap_after_ms"]) if item.get("gap_after_ms") is not None else default_gap,
                    "vocal_preset": item.get("vocal_preset"),
                    "tame_clicks": item.get("tame_clicks", (job.get("audio") or {}).get("tame_clicks", False)),
                    "se_layers": item.get("se_layers"),
                    "output_name": item.get("output_name"),
                }
            )
        return out

    def _segment_signature(self, seg: dict[str, Any]) -> str:
        key_fields = {
            "key_name": seg.get("key_name"),
            "voice": seg.get("voice"),
            "model": seg.get("model"),
            "language_code": seg.get("language_code"),
            "style": seg.get("style"),
            "text": seg.get("text"),
            "pitch_shift": round(float(seg.get("pitch_shift", 1.0)), 4),
            "omit_voice": bool(seg.get("omit_voice", False)),
        }
        return hashlib.sha256(json.dumps(key_fields, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()

    def _call_tts_with_resilience(
        self,
        seg: dict[str, Any],
        out_path: Path,
        *,
        max_retries: int = 2,
    ) -> dict[str, Any]:
        srv = self._get_server()
        cur_key = seg.get("key_name")
        cur_voice = seg.get("voice")
        failover_used = False
        last_exc: Exception | None = None

        for attempt in range(max_retries + 1):
            call_args: dict[str, Any] = {
                "model": seg["model"],
                "voice": cur_voice,
                "language_code": seg.get("language_code"),
                "pitch_shift": seg.get("pitch_shift", 1.0),
                "style": seg.get("style", ""),
                "text": seg["text"],
                "output_path": str(out_path),
                "omit_voice": bool(seg.get("omit_voice", False)),
                "ignore_budget": bool(seg.get("ignore_budget", False)),
            }
            if cur_key:
                call_args["key_name"] = cur_key
            try:
                res = srv._tool_generate_speech(call_args)
                if failover_used:
                    res = dict(res)
                    res["daemon_failover"] = {"from_key": seg.get("key_name"), "to_key": cur_key, "to_voice": cur_voice}
                return res
            except Exception as exc:
                last_exc = exc
                msg = str(exc)
                is_429 = bool(re.search(r"429|RESOURCE_EXHAUSTED|quota|rate.?limit", msg, flags=re.IGNORECASE))
                is_transient = is_429 or bool(
                    re.search(r"500|502|503|504|timeout|timed out|connection|reset|EOF|temporarily", msg, flags=re.IGNORECASE)
                )

                # Safe paired-voice failover on 429
                if is_429 and not failover_used and cur_key and cur_voice:
                    pair = self.custom_voice_failover_pairs.get((cur_key, cur_voice))
                    if pair:
                        self.logger.log(
                            "WARN",
                            "tts:429_paired_failover",
                            {"from": [cur_key, cur_voice], "to": list(pair), "error": msg[:200]},
                        )
                        cur_key, cur_voice = pair
                        failover_used = True
                        continue
                    # Prebuilt voice (not custom voice_*) can safely switch key1 <-> key2
                    if not str(cur_voice).startswith(("voice_", "voicekey_", "voices/")):
                        alt_key = "key2" if cur_key == "key1" else "key1"
                        self.logger.log(
                            "WARN",
                            "tts:429_prebuilt_failover",
                            {"from_key": cur_key, "to_key": alt_key, "voice": cur_voice},
                        )
                        cur_key = alt_key
                        failover_used = True
                        continue

                if attempt < max_retries and is_transient:
                    delay = 2.0 * (attempt + 1)
                    self.logger.log("WARN", "tts:transient_retry", {"attempt": attempt + 1, "delay_sec": delay, "error": msg[:200]})
                    self._sleep(delay)
                    continue
                raise

        assert last_exc is not None
        raise last_exc

    def _resolve_dispatch_queue_dir(self, dispatch: dict[str, Any]) -> tuple[Path, str]:
        q_raw = str(dispatch.get("queue") or "main").strip()
        q_low = q_raw.lower()
        if q_low in ("main", "coordinator", "default"):
            return self.dispatch_main_dir, "main"
        if q_low in ("group_bot", "gbot"):
            return self.dispatch_group_bot_dir, "group_bot"
        p = Path(q_raw)
        if p.is_absolute():
            kind = "group_bot" if "group_bot" in p.name.lower() else "custom"
            return p, kind
        raise ValueError(f"Unsupported dispatch.queue '{q_raw}'. Expected main|group_bot or absolute path.")

    def _validate_with_dispatch_ctl(self, payload: dict[str, Any], work_dir: Path) -> dict[str, Any]:
        if not self.dispatch_ctl_path.is_file():
            return {"ok": True, "skipped": True, "reason": "dispatch_ctl.cjs not found"}
        node_bin = str(self.node_exe) if self.node_exe.is_file() else (shutil.which("node") or "node")
        tmp_draft = work_dir / f"_validate_draft_{int(time.time() * 1000)}.json"
        atomic_write_json(tmp_draft, payload)
        try:
            cmd = [node_bin]
            if self.node_exe.is_file():
                cmd.append("--disable-warning=ExperimentalWarning")
            cmd.extend([str(self.dispatch_ctl_path), "validate", str(tmp_draft), "--json"])
            proc = run_subprocess(cmd, timeout=30)
            stdout = (proc.stdout or "").strip()
            parsed: dict[str, Any] = {}
            if stdout:
                try:
                    parsed = json.loads(stdout)
                except json.JSONDecodeError:
                    parsed = {"raw_stdout": stdout}
            if proc.returncode != 0 or parsed.get("ok") is False:
                err_msg = parsed.get("errors") or proc.stderr.strip() or stdout or f"exit {proc.returncode}"
                return {"ok": False, "errors": err_msg, "warnings": parsed.get("warnings") or []}
            return {"ok": True, "warnings": parsed.get("warnings") or []}
        finally:
            tmp_draft.unlink(missing_ok=True)

    def _snapshot_sent_logs(self) -> dict[Path, int]:
        offsets: dict[Path, int] = {}
        if not self.qq_runtime_dir.exists():
            return offsets
        for p in sorted(self.qq_runtime_dir.glob("sent*.log")):
            if p.is_file():
                try:
                    offsets[p] = p.stat().st_size
                except OSError:
                    offsets[p] = 0
        return offsets

    def _poll_sent_receipt(
        self,
        filename: str,
        queue_dir: Path,
        offsets: dict[Path, int],
        *,
        timeout_sec: float,
    ) -> dict[str, Any]:
        """Wait for sender_daemon to log SENT_* for `filename` in runtime/sent*.log (strict ordering barrier)."""
        start = time.monotonic()
        failed_dirs = [
            (self.qq_runtime_dir / "dispatch_failed", "dispatch_failed"),
            (self.qq_runtime_dir / "dispatch_rejected", "dispatch_rejected"),
        ]
        queue_file = queue_dir / filename
        fname_boundary_re = re.compile(rf"(?:^|\s){re.escape(filename)}(?:\s|$)")

        while True:
            # 1. Check dispatch_failed / dispatch_rejected for immediate rejection
            for fdir, fstatus in failed_dirs:
                if fdir.exists():
                    for fp in fdir.glob(f"*{Path(filename).stem}*"):
                        if fp.is_file() and fp.stat().st_mtime >= time.time() - 60:
                            return {
                                "filename": filename,
                                "status": fstatus,
                                "failed_file": str(fp),
                                "elapsed_sec": round(time.monotonic() - start, 2),
                            }

            # 2. Scan newly appended lines across sent*.log (primary: sent.log)
            log_files = list(self.qq_runtime_dir.glob("sent*.log")) if self.qq_runtime_dir.exists() else []
            for lf in sorted(log_files):
                if not lf.is_file():
                    continue
                off = offsets.get(lf, 0)
                try:
                    size = lf.stat().st_size
                    if size < off:
                        off = 0  # rotated
                    if size > off:
                        with lf.open("rb") as fh:
                            fh.seek(off)
                            chunk = fh.read().decode("utf-8", errors="replace")
                        for line in chunk.splitlines():
                            if fname_boundary_re.search(line) and ("SENT" in line or "status=" in line):
                                m_id = re.search(r"message_id=([^\s]+)", line)
                                m_st = re.search(r"status=([^\s]+)", line)
                                return {
                                    "filename": filename,
                                    "status": m_st.group(1) if m_st else "ok",
                                    "message_id": m_id.group(1) if m_id else None,
                                    "log_file": lf.name,
                                    "log_line": line.strip(),
                                    "elapsed_sec": round(time.monotonic() - start, 2),
                                }
                except OSError:
                    continue

            elapsed = time.monotonic() - start
            if elapsed >= timeout_sec:
                return {
                    "filename": filename,
                    "status": "timeout_unconfirmed",
                    "still_in_queue": queue_file.exists(),
                    "elapsed_sec": round(elapsed, 2),
                }
            self._sleep(min(0.25, max(0.05, timeout_sec - elapsed)))

    def _build_target_base(self, dispatch: dict[str, Any], queue_kind: str) -> dict[str, Any]:
        base: dict[str, Any] = {}
        if dispatch.get("group_id") is not None and str(dispatch.get("group_id")).strip() != "":
            base["group_id"] = str(dispatch["group_id"]).strip()
        elif dispatch.get("user_id") is not None and str(dispatch.get("user_id")).strip() != "":
            base["user_id"] = str(dispatch["user_id"]).strip()

        actor = str(dispatch.get("actor") or "").strip()
        if queue_kind == "group_bot" and not actor:
            actor = "group_bot"
        if actor:
            base["actor"] = actor

        if dispatch.get("allow_ack_seqs") and isinstance(dispatch.get("ack_seqs"), list) and dispatch["ack_seqs"]:
            base["ack_seqs"] = dispatch["ack_seqs"]
            if dispatch.get("based_on_seq") is not None:
                base["based_on_seq"] = dispatch["based_on_seq"]
        return base

    def _build_text_payload(self, spec: Any, base: dict[str, Any], dispatch: dict[str, Any]) -> dict[str, Any]:
        payload = dict(base)
        if isinstance(spec, str):
            msg = spec.strip()
            reply_id = str(dispatch.get("reply_id") or "").strip()
            if reply_id and not msg.startswith("[reply:"):
                msg = f"[reply:{reply_id}]{msg}"
            payload["message"] = msg
            if isinstance(dispatch.get("at_users"), list) and dispatch["at_users"] and "group_id" in payload:
                payload["at_users"] = [str(u) for u in dispatch["at_users"]]
            return payload
        if isinstance(spec, dict):
            # Merge draft fields while enforcing no accidental ack_seqs/force leakage
            for k, v in spec.items():
                if k in ("ack_seqs", "based_on_seq", "force") and not dispatch.get("allow_ack_seqs"):
                    continue
                payload[k] = v
            reply_id = str(spec.get("reply_id") or dispatch.get("reply_id") or "").strip()
            if reply_id and isinstance(payload.get("message"), str) and not payload["message"].startswith("[reply:"):
                payload["message"] = f"[reply:{reply_id}]{payload['message']}"
            payload.pop("reply_id", None)
            if "user_id" in payload:
                payload.pop("at_users", None)
            return payload
        raise ValueError(f"Unsupported translation/post_message item type: {type(spec).__name__}")

    def _execute_dispatch(
        self,
        job_id: str,
        dispatch: dict[str, Any],
        audio_paths: list[Path],
        work_dir: Path,
    ) -> dict[str, Any]:
        d_errs, _ = self._validate_dispatch_config(dispatch)
        if d_errs:
            raise ValueError("Invalid dispatch config: " + "; ".join(d_errs))

        queue_dir, queue_kind = self._resolve_dispatch_queue_dir(dispatch)
        queue_dir.mkdir(parents=True, exist_ok=True)
        base = self._build_target_base(dispatch, queue_kind)
        send_as = str(dispatch.get("send_as") or "voice").strip().lower()
        send_order = str(dispatch.get("send_order") or "voice_then_text").strip().lower()
        validate_enabled = bool(dispatch.get("validate_dispatch", True))
        wait_receipt_sec = float(dispatch.get("wait_receipt_sec", 30.0))
        post_send_delay_sec = float(dispatch.get("post_send_delay_sec", 0.4))
        fallback_interval_sec = float(dispatch.get("interval_sec", 2.0))

        # Build audio dispatch items
        audio_items: list[tuple[str, dict[str, Any], str]] = []
        base_voice_fn = str(dispatch.get("voice_filename") or f"tts_{job_id}.json").strip()
        if not base_voice_fn.endswith(".json"):
            base_voice_fn += ".json"

        for idx, ap in enumerate(audio_paths, start=1):
            if not ap.is_file():
                raise FileNotFoundError(f"Audio file missing before dispatch: {ap}")
            if len(audio_paths) == 1:
                fn = base_voice_fn
            else:
                stem = Path(base_voice_fn).stem
                fn = f"{stem}_{idx:02d}.json"
            if send_as in ("voice", "both"):
                v_payload = dict(base)
                v_payload["voice"] = ap.resolve().as_posix()
                audio_items.append((fn, v_payload, "audio"))
            if send_as in ("upload_file", "both"):
                f_fn = fn if send_as == "upload_file" else f"{Path(fn).stem}_file.json"
                f_payload = dict(base)
                upload_name = str(dispatch.get("upload_name") or ap.name)
                if len(audio_paths) > 1:
                    upload_name = ap.name
                f_payload["upload_file"] = {"path": ap.resolve().as_posix(), "name": upload_name}
                audio_items.append((f_fn, f_payload, "audio"))

        # Build text / translation / post_messages items
        text_items: list[tuple[str, dict[str, Any], str]] = []
        tr_spec = dispatch.get("translation")
        if tr_spec is None and dispatch.get("tr_message") is not None:
            tr_spec = dispatch.get("tr_message")
        if tr_spec is not None and send_order != "voice_only":
            tr_fn = str(dispatch.get("tr_filename") or f"tts_{job_id}_tr.json").strip()
            if not tr_fn.endswith(".json"):
                tr_fn += ".json"
            text_items.append((tr_fn, self._build_text_payload(tr_spec, base, dispatch), "text"))

        post_msgs = dispatch.get("post_messages")
        if isinstance(post_msgs, list) and send_order != "voice_only":
            for i, pm in enumerate(post_msgs, start=1):
                pm_fn = f"tts_{job_id}_post_{i:02d}.json"
                if isinstance(pm, dict) and pm.get("filename"):
                    pm_fn = str(pm["filename"]).strip()
                    if not pm_fn.endswith(".json"):
                        pm_fn += ".json"
                    pm_clean = {k: v for k, v in pm.items() if k != "filename"}
                else:
                    pm_clean = pm
                text_items.append((pm_fn, self._build_text_payload(pm_clean, base, dispatch), "text"))

        # Pre-validate ALL payloads BEFORE enqueuing anything (all-or-nothing safety!)
        validation_results: list[dict[str, Any]] = []
        if validate_enabled:
            for fn, pl, kind in audio_items + text_items:
                vres = self._validate_with_dispatch_ctl(pl, work_dir)
                validation_results.append({"filename": fn, "kind": kind, **vres})
                if not vres.get("ok"):
                    raise RuntimeError(f"dispatch_ctl validate rejected {fn}: {vres.get('errors')}")

        ordered = (text_items + audio_items) if send_order == "text_then_voice" else (audio_items + text_items)
        receipts: list[dict[str, Any]] = []
        for idx, (fn, pl, kind) in enumerate(ordered):
            offsets = self._snapshot_sent_logs()
            atomic_write_json(queue_dir / fn, pl)
            self.logger.log("INFO", "dispatch:enqueued", {"job_id": job_id, "queue": queue_kind, "file": fn, "kind": kind})

            if wait_receipt_sec > 0:
                per_timeout = wait_receipt_sec if kind == "audio" else min(wait_receipt_sec, 15.0)
                rcpt = self._poll_sent_receipt(fn, queue_dir, offsets, timeout_sec=per_timeout)
                receipts.append(rcpt)
                if str(rcpt.get("status") or "").lower() in ("dispatch_failed", "dispatch_rejected", "failed", "error"):
                    detail = rcpt.get("failed_file") or rcpt.get("log_line") or rcpt.get("status")
                    raise RuntimeError(f"sender_daemon failed/rejected {fn}: {detail}")
                if idx < len(ordered) - 1 and post_send_delay_sec > 0:
                    self._sleep(post_send_delay_sec)
            else:
                receipts.append({"filename": fn, "status": "enqueued_no_wait"})
                if idx < len(ordered) - 1 and fallback_interval_sec > 0:
                    self._sleep(fallback_interval_sec)

        return {
            "ok": True,
            "queue": queue_kind,
            "queue_dir": str(queue_dir),
            "send_as": send_as,
            "send_order": send_order,
            "validation": validation_results,
            "receipts": receipts,
        }

    def _run_synthesize(self, job_id: str, job: dict[str, Any], *, force_regen_override: set[int] | None = None) -> dict[str, Any]:
        errors, schema_warnings = self.validate_job_schema(job)
        if errors:
            raise ValueError("Schema validation failed: " + "; ".join(errors))

        mode = self._infer_mode(job)
        job_work_dir = self.work_dir / job_id
        job_work_dir.mkdir(parents=True, exist_ok=True)

        audio_cfg = job.get("audio") if isinstance(job.get("audio"), dict) else {}
        qc_cfg = job.get("qc_checks") if isinstance(job.get("qc_checks"), dict) else {}
        norm_cfg = _normalize_config(audio_cfg.get("normalize", job.get("normalize")))
        default_vocal_preset = audio_cfg.get("vocal_preset", job.get("vocal_preset"))
        bgm_cfg = audio_cfg.get("bgm", job.get("bgm"))
        sfx_preset = audio_cfg.get("sfx_preset", job.get("sfx_preset"))
        sfx_tracks = audio_cfg.get("sfx_tracks", job.get("sfx_tracks"))
        se_stems_cfg = audio_cfg.get("se_stems") if isinstance(audio_cfg.get("se_stems"), dict) else None
        se_cocoon_cfg = audio_cfg.get("se_cocoon") if isinstance(audio_cfg.get("se_cocoon"), dict) else None
        pan_profile = str(
            audio_cfg.get("pan_profile")
            or ("binaural_360" if (se_stems_cfg or se_cocoon_cfg) else "standard")
        ).strip().lower()
        crossfade_ms = int(audio_cfg.get("crossfade_ms", job.get("crossfade_ms", 0)) or 0)
        lead_in_ms = int(audio_cfg.get("lead_in_ms", 250 if (se_stems_cfg or se_cocoon_cfg) else 0) or 0)
        tail_pad_ms = int(audio_cfg.get("tail_pad_ms", 600 if (se_stems_cfg or se_cocoon_cfg) else 0) or 0)
        master_gain_db = float(audio_cfg.get("master_gain_db", 0.0) or 0.0)
        master_limiter = bool(audio_cfg.get("master_limiter", True))
        master_limiter_limit = float(audio_cfg.get("master_limiter_limit", 0.92))
        out_format = str(audio_cfg.get("format") or job.get("output_format") or "wav").strip().lower().lstrip(".")
        if out_format not in ("wav", "mp3"):
            raise ValueError(f"Unsupported output format '{out_format}'. Expected wav|mp3.")

        qc_warnings: list[str] = list(schema_warnings)
        cost_by_key: dict[str, float] = {}
        rem_by_key: dict[str, Any] = {}
        segment_reports: list[dict[str, Any]] = []
        output_audio_paths: list[Path] = []
        timeline_info: dict[str, Any] | None = None

        if mode == "dialogue":
            srv = self._get_server()
            raw_out = job_work_dir / "dialogue_raw.wav"
            call_args = {
                "speakers": job["speakers"],
                "turns": job["turns"],
                "model": str(job.get("model") or "gemini-3.8-flash-tts").strip(),
                "language_code": job.get("language_code"),
                "pitch_shift": float(job.get("pitch_shift", 1.0)),
                "output_path": str(raw_out),
                "ignore_budget": bool(job.get("ignore_budget", False)),
            }
            if job.get("key_name"):
                call_args["key_name"] = job["key_name"]
            res = srv._tool_generate_dialogue(call_args)
            usage = res.get("usage") or {}
            k = str(usage.get("key_name") or job.get("key_name") or "default")
            cost_by_key[k] = round(cost_by_key.get(k, 0.0) + float(usage.get("cost_usd") or 0.0), 6)
            rem_by_key[k] = usage.get("key_remaining_usd")

            has_stereo = bool(bgm_cfg or sfx_preset or sfx_tracks) or int(audio_cfg.get("channels", 1)) == 2
            target_channels = 2 if has_stereo else 1
            target_sr = int(audio_cfg.get("sample_rate", 44100 if (bgm_cfg or sfx_preset or sfx_tracks) else 24000))
            proc_wav = job_work_dir / "dialogue_proc.wav"
            seg_stats = process_segment_audio(
                raw_out,
                proc_wav,
                target_sample_rate=target_sr,
                target_channels=target_channels,
                normalize_cfg=norm_cfg,
                vocal_preset=default_vocal_preset,
            )
            final_path = self._resolve_final_output_path(job_id, job, out_format)
            apply_master_mix_and_encode(
                proc_wav,
                final_path,
                sample_rate=target_sr,
                channels=target_channels,
                bgm_cfg=bgm_cfg,
                sfx_preset=sfx_preset,
                sfx_tracks=sfx_tracks,
                lead_in_ms=lead_in_ms,
                tail_pad_ms=tail_pad_ms,
                master_gain_db=master_gain_db,
                master_limiter=master_limiter,
                sfx_dir=self.sfx_dir,
                warnings_out=qc_warnings,
            )
            output_audio_paths.append(final_path)
            segment_reports.append({"idx": 1, "role": "dialogue", "raw_wav": str(raw_out), "proc_wav": str(proc_wav), **seg_stats, "usage": usage})
        else:
            segs = self._normalize_segments(job)
            auto_fix_tags = bool(job.get("auto_fix_tags", True))
            strict_tags = bool(job.get("strict_tags", False))
            auto_fix_kana = job.get("auto_fix_kana", "safe")
            custom_kana = job.get("custom_kana_replacements")

            # Determine output channels & sample rate
            any_se_layers = any(isinstance(s.get("se_layers"), list) and len(s["se_layers"]) > 0 for s in segs)
            use_binaural_timeline = mode == "concat" and bool(se_stems_cfg or se_cocoon_cfg or any_se_layers)
            any_pan = any(s.get("pan") is not None for s in segs)
            has_bg = bool(bgm_cfg or sfx_preset or sfx_tracks or use_binaural_timeline)
            explicit_ch = audio_cfg.get("channels", job.get("channels"))
            if explicit_ch is not None:
                target_channels = 2 if int(explicit_ch) == 2 else 1
            else:
                target_channels = 2 if (any_pan or has_bg) else 1
            default_sr = 44100 if has_bg else 24000
            target_sr = int(audio_cfg.get("sample_rate", job.get("sample_rate", default_sr)))
            # When using unified binaural timeline mixer, prep dialogue clips in mono and pan in mix_filter.txt
            seg_channels = 1 if use_binaural_timeline else target_channels

            # Load segment hash cache manifest
            manifest_path = job_work_dir / "cache_manifest.json"
            manifest: dict[str, Any] = {}
            if manifest_path.is_file():
                try:
                    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                except Exception:
                    manifest = {}

            force_regen: set[int] = set(force_regen_override or ())
            for field in ("retry_segments", "force_regen_segments", "regen_segments"):
                vals = job.get(field)
                if isinstance(vals, list):
                    for v in vals:
                        try:
                            force_regen.add(int(v))
                        except (TypeError, ValueError):
                            pass
            no_cache = bool(job.get("no_cache", False))

            proc_wavs: list[Path] = []
            gap_ms_list: list[int] = []
            max_seg_sec = float(qc_cfg.get("max_segment_sec", 0) or 0)

            for s in segs:
                idx = s["idx"]
                clean_text, text_warns = sanitize_segment_text(
                    s["text"],
                    language_code=s.get("language_code"),
                    auto_fix_tags=auto_fix_tags,
                    strict_tags=strict_tags,
                    auto_fix_kana=auto_fix_kana,
                    custom_kana_replacements=custom_kana,
                    kanji_safe_fixes=self.kanji_safe_fixes,
                    kanji_high_risk_hints=self.kanji_high_risk_hints,
                    seg_label=f"seg_{idx}",
                )
                s["text"] = clean_text
                qc_warnings.extend(text_warns)

                pan_spec = parse_pan_spec(s.get("pan"), pan_profile=pan_profile)
                sig = self._segment_signature(s)
                raw_wav = job_work_dir / f"seg_{idx:02d}_raw.wav"
                proc_wav = job_work_dir / f"seg_{idx:02d}_proc.wav"

                cached_entry = manifest.get(str(idx)) if isinstance(manifest.get(str(idx)), dict) else None
                cache_hit = (
                    not no_cache
                    and idx not in force_regen
                    and cached_entry is not None
                    and cached_entry.get("sig") == sig
                    and raw_wav.is_file()
                    and raw_wav.stat().st_size > 44
                )

                if cache_hit:
                    usage = {"cost_usd": 0.0, "cached": True, "key_name": s.get("key_name")}
                    self.logger.log("INFO", "segment:cache_hit", {"job_id": job_id, "idx": idx})
                else:
                    tts_res = self._call_tts_with_resilience(s, raw_wav)
                    usage = tts_res.get("usage") or {}
                    used_k = str(usage.get("key_name") or s.get("key_name") or "default")
                    c_usd = float(usage.get("cost_usd") or 0.0)
                    cost_by_key[used_k] = round(cost_by_key.get(used_k, 0.0) + c_usd, 6)
                    if usage.get("key_remaining_usd") is not None:
                        rem_by_key[used_k] = usage.get("key_remaining_usd")
                    manifest[str(idx)] = {
                        "sig": sig,
                        "key_name": used_k,
                        "voice": s["voice"],
                        "updated_at": utc_now_iso(),
                    }
                    atomic_write_json(manifest_path, manifest)

                seg_norm_cfg = _normalize_config(s["normalize"]) if s.get("normalize") is not None else norm_cfg
                seg_stats = process_segment_audio(
                    raw_wav,
                    proc_wav,
                    target_sample_rate=target_sr,
                    target_channels=seg_channels,
                    normalize_cfg=seg_norm_cfg,
                    gain_db=s.get("gain_db"),
                    pan_spec=None if use_binaural_timeline else pan_spec,
                    speed=s.get("speed"),
                    trim_silence=s.get("trim_silence", False),
                    fade_in_ms=s.get("fade_in_ms", 0),
                    fade_out_ms=s.get("fade_out_ms", 0),
                    vocal_preset=s.get("vocal_preset") or default_vocal_preset,
                    tame_clicks=s.get("tame_clicks", False),
                )

                if max_seg_sec > 0 and seg_stats["duration_seconds"] > max_seg_sec:
                    qc_warnings.append(
                        f"seg_{idx}: duration {seg_stats['duration_seconds']}s exceeds max_segment_sec ({max_seg_sec}s)"
                    )
                long_sils = [ev for ev in seg_stats.get("silence_events") or [] if ev["duration"] >= 1.2]
                if long_sils:
                    qc_warnings.append(f"seg_{idx}: detected {len(long_sils)} long silence gap(s) >=1.2s")

                proc_wavs.append(proc_wav)
                gap_ms_list.append(int(s.get("gap_after_ms", 150)))
                segment_reports.append(
                    {
                        "idx": idx,
                        "role": s["role"],
                        "key_name": s.get("key_name"),
                        "voice": s["voice"],
                        "cache_hit": cache_hit,
                        "pan": s.get("pan"),
                        "raw_wav": str(raw_wav),
                        "proc_wav": str(proc_wav),
                        **seg_stats,
                        "cost_usd": float(usage.get("cost_usd") or 0.0),
                    }
                )

            if mode == "batch":
                batch_out_dir = self._resolve_batch_output_dir(job_id, job)
                batch_out_dir.mkdir(parents=True, exist_ok=True)
                for s, pw, rep in zip(segs, proc_wavs, segment_reports):
                    fname = str(s.get("output_name") or f"{job_id}_{s['idx']:02d}.{out_format}").strip()
                    if not Path(fname).suffix:
                        fname += f".{out_format}"
                    dest = batch_out_dir / fname
                    apply_master_mix_and_encode(
                        pw,
                        dest,
                        sample_rate=target_sr,
                        channels=target_channels,
                        bgm_cfg=bgm_cfg,
                        sfx_preset=sfx_preset,
                        sfx_tracks=sfx_tracks,
                        lead_in_ms=lead_in_ms,
                        tail_pad_ms=tail_pad_ms,
                        master_gain_db=master_gain_db,
                        master_limiter=master_limiter,
                        sfx_dir=self.sfx_dir,
                        warnings_out=qc_warnings,
                    )
                    rep["output_audio"] = str(dest)
                    output_audio_paths.append(dest)
            elif use_binaural_timeline:
                # Prep reusable SE stems (file path, relative sfx_dir file, or cached inline TTS)
                se_stems_prepped: dict[str, dict[str, Any]] = {}
                for stem_name, stem_spec in (se_stems_cfg or {}).items():
                    if not isinstance(stem_spec, dict):
                        continue
                    src_file: Path | None = None
                    if isinstance(stem_spec.get("tts"), dict):
                        st_tts = dict(stem_spec["tts"])
                        st_v, st_k, _ = resolve_voice_and_key(
                            st_tts.get("voice"),
                            st_tts.get("key_name"),
                            default_voice=self.default_voice,
                            default_key_name=self.default_key_name,
                            voice_aliases=self.voice_aliases,
                        )
                        st_seg = {
                            "key_name": st_k,
                            "voice": st_v,
                            "model": str(st_tts.get("model") or "gemini-3.8-flash-tts"),
                            "language_code": st_tts.get("language_code") or "ja-JP",
                            "style": str(st_tts.get("style") or "Close-mic soft breathy ASMR vocal breathing only."),
                            "text": str(st_tts.get("text") or "<breath> <sigh>"),
                            "pitch_shift": float(st_tts.get("pitch_shift", 1.0)),
                            "omit_voice": False,
                            "ignore_budget": bool(st_tts.get("ignore_budget", False)),
                        }
                        st_sig = self._segment_signature(st_seg)
                        st_raw = job_work_dir / f"se_{safe_job_id(stem_name)}_raw.wav"
                        st_key = f"se:{stem_name}"
                        if not no_cache and isinstance(manifest.get(st_key), dict) and manifest[st_key].get("sig") == st_sig and st_raw.is_file():
                            pass
                        else:
                            st_res = self._call_tts_with_resilience(st_seg, st_raw)
                            u = st_res.get("usage") or {}
                            uk = str(u.get("key_name") or st_k or "default")
                            cost_by_key[uk] = round(cost_by_key.get(uk, 0.0) + float(u.get("cost_usd") or 0.0), 6)
                            if u.get("key_remaining_usd") is not None:
                                rem_by_key[uk] = u.get("key_remaining_usd")
                            manifest[st_key] = {"sig": st_sig, "updated_at": utc_now_iso()}
                            atomic_write_json(manifest_path, manifest)
                        src_file = st_raw
                    else:
                        raw_p = str(stem_spec.get("path") or stem_spec.get("file") or "").strip()
                        if raw_p:
                            cand = Path(raw_p)
                            if not cand.is_absolute():
                                cand = self.sfx_dir / cand
                            if cand.is_file():
                                src_file = cand
                            else:
                                qc_warnings.append(f"se_stem '{stem_name}' skipped (missing): {raw_p}")
                    if src_file is not None:
                        se_out = job_work_dir / f"se_{safe_job_id(stem_name)}_clean.wav"
                        se_stems_prepped[stem_name] = prep_se_stem(src_file, se_out, stem_spec, sample_rate=target_sr)

                dialogue_items = [
                    {
                        "idx": s["idx"],
                        "role": s["role"],
                        "file": pw,
                        "duration_seconds": rep["duration_seconds"],
                        "gap_after_ms": s.get("gap_after_ms", 250),
                        "pan": s.get("pan") or "C",
                        "se_layers": s.get("se_layers"),
                    }
                    for s, pw, rep in zip(segs, proc_wavs, segment_reports)
                ]
                final_path = self._resolve_final_output_path(job_id, job, out_format)
                timeline_info = mix_binaural_timeline(
                    dialogue_items,
                    se_stems_prepped,
                    final_path,
                    work_dir=job_work_dir,
                    sample_rate=target_sr,
                    lead_in_ms=lead_in_ms,
                    tail_pad_ms=tail_pad_ms,
                    pan_profile=pan_profile,
                    se_cocoon=se_cocoon_cfg,
                    master_gain_db=master_gain_db,
                    master_limiter_limit=master_limiter_limit,
                    warnings_out=qc_warnings,
                )
                output_audio_paths.append(final_path)
            else:
                stitched_wav = job_work_dir / "stitched_voice.wav"
                stitch_segments(
                    proc_wavs,
                    stitched_wav,
                    work_dir=job_work_dir,
                    sample_rate=target_sr,
                    channels=target_channels,
                    gap_ms_list=gap_ms_list,
                    crossfade_ms=crossfade_ms,
                )
                final_path = self._resolve_final_output_path(job_id, job, out_format)
                apply_master_mix_and_encode(
                    stitched_wav,
                    final_path,
                    sample_rate=target_sr,
                    channels=target_channels,
                    bgm_cfg=bgm_cfg,
                    sfx_preset=sfx_preset,
                    sfx_tracks=sfx_tracks,
                    lead_in_ms=lead_in_ms,
                    tail_pad_ms=tail_pad_ms,
                    master_gain_db=master_gain_db,
                    master_limiter=master_limiter,
                    sfx_dir=self.sfx_dir,
                    warnings_out=qc_warnings,
                )
                output_audio_paths.append(final_path)

        # Final audio metrics
        final_metrics = [analyze_audio(p, detect_silence=False) for p in output_audio_paths]
        total_duration = round(sum(m["duration_seconds"] for m in final_metrics), 2)
        max_total_sec = float(qc_cfg.get("max_total_sec", 0) or 0)
        if max_total_sec > 0 and total_duration > max_total_sec:
            qc_warnings.append(f"final: total duration {total_duration}s exceeds max_total_sec ({max_total_sec}s)")

        # Decide qc_mode: explicit wins; else no dispatch -> done, single -> auto_send, multi/batch -> stage_for_qc
        dispatch = job.get("dispatch") if isinstance(job.get("dispatch"), dict) else None
        raw_qc_mode = str(job.get("qc_mode") or "").strip().lower()
        if raw_qc_mode in ("auto_send", "stage_for_qc", "synthesize_only"):
            qc_mode = raw_qc_mode
        elif dispatch is None:
            qc_mode = "synthesize_only"
        elif mode in ("single", "dialogue") and not (bgm_cfg or sfx_preset or sfx_tracks):
            qc_mode = "auto_send"
        else:
            qc_mode = "stage_for_qc"

        # Auto-downgrade to stage_for_qc if qc_warnings exist and downgrade_on_qc_warn is enabled
        if qc_mode == "auto_send" and qc_warnings and bool(qc_cfg.get("stage_on_warn", False)):
            qc_mode = "stage_for_qc"
            qc_warnings.append("auto-downgraded to stage_for_qc due to QC warnings")

        result: dict[str, Any] = {
            "ok": True,
            "job_id": job_id,
            "mode": mode,
            "qc_mode": qc_mode,
            "status": "ready_for_qc" if qc_mode == "stage_for_qc" else "done",
            "output_audio": str(output_audio_paths[0]) if len(output_audio_paths) == 1 else None,
            "output_audios": [str(p) for p in output_audio_paths],
            "final_metrics": final_metrics[0] if len(final_metrics) == 1 else final_metrics,
            "total_duration_seconds": total_duration,
            "segments": segment_reports,
            **({"binaural_timeline": timeline_info} if timeline_info is not None else {}),
            "qc_warnings": qc_warnings,
            "cost_by_key": cost_by_key,
            "total_cost_usd": round(sum(cost_by_key.values()), 6),
            "remaining_by_key": rem_by_key,
            "work_dir": str(job_work_dir),
            "completed_at": utc_now_iso(),
        }

        if qc_mode == "auto_send" and dispatch is not None:
            result["dispatch_result"] = self._execute_dispatch(job_id, dispatch, output_audio_paths, job_work_dir)
            result["status"] = "done"

        return result

    def _resolve_final_output_path(self, job_id: str, job: dict[str, Any], out_format: str) -> Path:
        raw = str(job.get("output_path") or job.get("output_wav") or "").strip()
        if raw:
            p = Path(raw)
            if not p.is_absolute():
                p = self.output_root / p
            if not p.suffix:
                p = p.with_suffix(f".{out_format}")
            return p
        return self.output_root / f"{job_id}.{out_format}"

    def _resolve_batch_output_dir(self, job_id: str, job: dict[str, Any]) -> Path:
        raw = str(job.get("output_dir") or "").strip()
        if raw:
            p = Path(raw)
            return p if p.is_absolute() else (self.output_root / p)
        return self.output_root / job_id

    def _handle_approve(self, job: dict[str, Any]) -> dict[str, Any]:
        target_id = safe_job_id(str(job.get("job_id") or ""))
        staged_job_path = self.ready_dir / f"{target_id}.json"
        staged_res_path = self.ready_dir / f"{target_id}.result.json"
        if not staged_res_path.is_file():
            raise FileNotFoundError(f"No staged QC result found in ready_for_qc for job_id='{target_id}'.")

        staged_job = json.loads(staged_job_path.read_text(encoding="utf-8-sig")) if staged_job_path.is_file() else {}
        staged_res = json.loads(staged_res_path.read_text(encoding="utf-8-sig"))

        dispatch = dict(staged_job.get("dispatch") or {})
        if isinstance(job.get("dispatch"), dict):
            dispatch.update(job["dispatch"])
        if not dispatch:
            raise ValueError(f"Approved job '{target_id}' has no dispatch target configured.")

        audio_paths = [Path(p) for p in (staged_res.get("output_audios") or []) if p]
        if not audio_paths and staged_res.get("output_audio"):
            audio_paths = [Path(staged_res["output_audio"])]
        if not audio_paths:
            raise ValueError(f"Approved job '{target_id}' has no audio outputs to dispatch.")

        job_work_dir = self.work_dir / target_id
        job_work_dir.mkdir(parents=True, exist_ok=True)
        dispatch_result = self._execute_dispatch(target_id, dispatch, audio_paths, job_work_dir)

        staged_res["status"] = "done"
        staged_res["approved_at"] = utc_now_iso()
        staged_res["dispatch_result"] = dispatch_result

        # Move staged job & result into done/
        if staged_job_path.is_file():
            os.replace(staged_job_path, self.done_dir / f"{target_id}.json")
        atomic_write_json(self.done_dir / f"{target_id}.result.json", staged_res)
        staged_res_path.unlink(missing_ok=True)
        return staged_res

    def _handle_retry(self, job: dict[str, Any]) -> dict[str, Any]:
        target_id = safe_job_id(str(job.get("job_id") or ""))
        # Locate base job spec in ready_for_qc/, failed/, or done/
        base_job_path: Path | None = None
        for d in (self.ready_dir, self.failed_dir, self.done_dir):
            cand = d / f"{target_id}.json"
            if cand.is_file():
                base_job_path = cand
                break
        if base_job_path is None:
            raise FileNotFoundError(f"Cannot retry job_id='{target_id}': original job JSON not found in ready_for_qc/failed/done.")

        merged = json.loads(base_job_path.read_text(encoding="utf-8-sig"))
        merged["action"] = "synthesize"
        merged["job_id"] = target_id

        # Patch specific segments if `segment_patches` or `segments` provided
        if isinstance(job.get("segment_patches"), dict) and isinstance(merged.get("segments"), list):
            for k_str, patch in job["segment_patches"].items():
                try:
                    k_idx = int(k_str)
                except ValueError:
                    continue
                for i, s in enumerate(merged["segments"], start=1):
                    if int(s.get("idx") or i) == k_idx and isinstance(patch, dict):
                        s.update(patch)
        elif isinstance(job.get("segments"), list):
            merged["segments"] = job["segments"]

        for key in ("audio", "dispatch", "notify", "qc_mode", "qc_checks", "defaults", "output_path", "output_wav"):
            if key in job:
                if isinstance(job[key], dict) and isinstance(merged.get(key), dict):
                    merged[key] = {**merged[key], **job[key]}
                else:
                    merged[key] = job[key]

        force_set: set[int] = set()
        for f in ("retry_segments", "force_regen_segments", "regen_segments"):
            if isinstance(job.get(f), list):
                for v in job[f]:
                    force_set.add(int(v))

        res = self._run_synthesize(target_id, merged, force_regen_override=force_set)
        # Clean old error or staged markers before writing new state
        (self.failed_dir / f"{target_id}.error.json").unlink(missing_ok=True)
        (self.failed_dir / f"{target_id}.json").unlink(missing_ok=True)
        if res["status"] == "ready_for_qc":
            atomic_write_json(self.ready_dir / f"{target_id}.json", merged)
            atomic_write_json(self.ready_dir / f"{target_id}.result.json", res)
        else:
            (self.ready_dir / f"{target_id}.json").unlink(missing_ok=True)
            (self.ready_dir / f"{target_id}.result.json").unlink(missing_ok=True)
            atomic_write_json(self.done_dir / f"{target_id}.json", merged)
            atomic_write_json(self.done_dir / f"{target_id}.result.json", res)
        return res

    def process_file(self, pending_path: Path) -> dict[str, Any]:
        """Claim a single pending JSON file atomically and execute it."""
        self.ensure_dirs()
        proc_path = self.processing_dir / pending_path.name
        try:
            os.replace(pending_path, proc_path)
        except OSError as exc:
            return {"ok": False, "skipped": True, "reason": f"claim_failed: {exc}"}

        job_id = safe_job_id(pending_path.stem)
        job: dict[str, Any] = {}
        action = "synthesize"
        try:
            job = json.loads(proc_path.read_text(encoding="utf-8-sig"))
            if not isinstance(job, dict):
                raise ValueError("Job JSON root must be an object.")
            job_id = safe_job_id(str(job.get("job_id") or pending_path.stem))
            job["job_id"] = job_id
            action = str(job.get("action") or "synthesize").strip().lower()

            self.logger.log("INFO", "job:start", {"job_id": job_id, "action": action, "file": pending_path.name})
            self.write_status(state=f"processing:{job_id}")

            if action == "status":
                res = {"ok": True, "job_id": job_id, "action": "status", "data": self._get_server()._tool_status(), "completed_at": utc_now_iso()}
                os.replace(proc_path, self.done_dir / f"{job_id}.json")
                atomic_write_json(self.done_dir / f"{job_id}.result.json", res)
            elif action == "usage":
                res = {"ok": True, "job_id": job_id, "action": "usage", "data": self._get_server()._tool_usage(job.get("args") or {}), "completed_at": utc_now_iso()}
                os.replace(proc_path, self.done_dir / f"{job_id}.json")
                atomic_write_json(self.done_dir / f"{job_id}.result.json", res)
            elif action == "list_voices":
                res = {"ok": True, "job_id": job_id, "action": "list_voices", "data": self._get_server()._tool_list_voices(job.get("args") or {}), "completed_at": utc_now_iso()}
                os.replace(proc_path, self.done_dir / f"{job_id}.json")
                atomic_write_json(self.done_dir / f"{job_id}.result.json", res)
            elif action == "approve":
                res = self._handle_approve(job)
                proc_path.unlink(missing_ok=True)
            elif action == "retry":
                res = self._handle_retry(job)
                proc_path.unlink(missing_ok=True)
            else:
                res = self._run_synthesize(job_id, job)
                if res["status"] == "ready_for_qc":
                    os.replace(proc_path, self.ready_dir / f"{job_id}.json")
                    atomic_write_json(self.ready_dir / f"{job_id}.result.json", res)
                    self.stats["jobs_staged_qc"] += 1
                else:
                    os.replace(proc_path, self.done_dir / f"{job_id}.json")
                    atomic_write_json(self.done_dir / f"{job_id}.result.json", res)
                    self.stats["jobs_completed"] += 1

            if action in ("approve", "status", "usage", "list_voices"):
                self.stats["jobs_completed"] += 1
            elif action == "retry":
                if res.get("status") == "ready_for_qc":
                    self.stats["jobs_staged_qc"] += 1
                else:
                    self.stats["jobs_completed"] += 1

            self.stats["last_job_id"] = job_id
            self.stats["last_job_status"] = res.get("status") or "done"
            self.logger.log("INFO", "job:done", {"job_id": job_id, "status": res.get("status"), "cost_usd": res.get("total_cost_usd")})
            self.write_status(state="idle")

            # Phase 1: Enqueue async push notification (non-blocking)
            self._maybe_enqueue_notification(job, res)
            return res

        except Exception as exc:
            err_payload = {
                "ok": False,
                "job_id": job_id,
                "error": str(exc),
                "error_type": type(exc).__name__,
                "traceback": traceback.format_exc(),
                "work_dir": str(self.work_dir / job_id),
                "failed_at": utc_now_iso(),
            }
            if proc_path.exists():
                try:
                    if action in ("retry", "approve"):
                        # Preserve any original full segments[] spec in failed/{job_id}.json
                        os.replace(proc_path, self.failed_dir / f"{pending_path.stem}.action.failed.json")
                    else:
                        os.replace(proc_path, self.failed_dir / f"{job_id}.json")
                except OSError:
                    pass
            err_file = (
                self.failed_dir / f"{pending_path.stem}.action.error.json"
                if action in ("retry", "approve")
                else self.failed_dir / f"{job_id}.error.json"
            )
            atomic_write_json(err_file, err_payload)
            self.stats["jobs_failed"] += 1
            self.stats["last_job_id"] = job_id
            self.stats["last_job_status"] = "failed"
            self.logger.log("ERROR", "job:failed", {"job_id": job_id, "error": str(exc)})
            self.write_status(state="idle")
            self._maybe_enqueue_notification(job, {**err_payload, "status": "failed", "result_file": str(err_file)})
            return err_payload

    def _maybe_enqueue_notification(self, job: dict[str, Any], res: dict[str, Any]) -> None:
        try:
            raw_notify = job.get("notify") if isinstance(job, dict) else None
            # For approve/retry without explicit notify, inherit from base job if available
            if raw_notify is None and isinstance(job, dict) and job.get("action") in ("approve", "retry"):
                jid = safe_job_id(str(job.get("job_id") or ""))
                for d in (self.done_dir, self.ready_dir, self.failed_dir):
                    cand = d / f"{jid}.json"
                    if cand.is_file():
                        try:
                            base_j = json.loads(cand.read_text(encoding="utf-8-sig"))
                            if isinstance(base_j, dict) and base_j.get("notify") is not None:
                                raw_notify = base_j.get("notify")
                                break
                        except Exception:
                            pass
            cfg = normalize_notify_config(raw_notify, self.default_notify)
            if not cfg:
                return
            event = str(res.get("status") or ("done" if res.get("ok") else "failed")).strip().lower()
            jid = str(res.get("job_id") or (job.get("job_id") if isinstance(job, dict) else ""))
            res_file = res.get("result_file")
            if not res_file:
                if event == "ready_for_qc":
                    res_file = str(self.ready_dir / f"{jid}.result.json")
                elif event == "done":
                    res_file = str(self.done_dir / f"{jid}.result.json")
                else:
                    res_file = str(self.failed_dir / f"{jid}.error.json")
            self.notifier.enqueue(
                cfg,
                {
                    "job_id": jid,
                    "event": event,
                    "ok": bool(res.get("ok")),
                    "output_audio": res.get("output_audio"),
                    "output_audios": res.get("output_audios"),
                    "duration_seconds": res.get("total_duration_seconds"),
                    "total_cost_usd": res.get("total_cost_usd"),
                    "qc_warnings": res.get("qc_warnings") or [],
                    "error": res.get("error"),
                    "result_file": res_file,
                    "completed_at": res.get("completed_at"),
                    "failed_at": res.get("failed_at"),
                },
            )
        except Exception as exc:
            self.logger.log("WARN", "notify:enqueue_error", {"error": str(exc)})

    def flush_notifications_once(self, *, ignore_coalesce: bool = True) -> list[dict[str, Any]]:
        return self.notifier.flush_once(ignore_coalesce=ignore_coalesce)

    def drain_once(self) -> list[dict[str, Any]]:
        self.ensure_dirs()
        self.recover_orphaned_processing()
        results: list[dict[str, Any]] = []
        for p in self._list_pending_files():
            results.append(self.process_file(p))
        self.notifier.flush_once(ignore_coalesce=True)
        self.write_status(state="idle")
        return results

    def run_forever(self) -> int:
        self.ensure_dirs()
        lock = SingleInstanceLock(self.queue_root)
        if not lock.acquire():
            sys.stderr.write(f"[tts_queue_daemon] Another instance is already running for {self.queue_root}\n")
            return 2

        def _on_signal(_signum: int, _frame: Any) -> None:
            self._stop_requested = True

        signal.signal(signal.SIGINT, _on_signal)
        signal.signal(signal.SIGTERM, _on_signal)

        self.notifier.start()
        try:
            recovered = self.recover_orphaned_processing()
            self.logger.log("INFO", "daemon:started", {"pid": os.getpid(), "queue_root": str(self.queue_root), "recovered": recovered})
            self.write_status(state="idle")
            last_hb = time.monotonic()

            while not self._stop_requested:
                pending = self._list_pending_files()
                if pending:
                    for p in pending:
                        if self._stop_requested:
                            break
                        self.process_file(p)
                    last_hb = time.monotonic()
                else:
                    if time.monotonic() - last_hb >= 10.0:
                        self.write_status(state="idle")
                        last_hb = time.monotonic()
                    self._sleep(self.poll_interval_sec)

            self.logger.log("INFO", "daemon:stopped", {"pid": os.getpid()})
            self.write_status(state="stopped")
            return 0
        finally:
            self.notifier.stop(timeout_sec=3.0)
            lock.release()


def parse_cli(argv: list[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Declarative JSON polling daemon for Google AI Studio Gemini TTS.")
    p.add_argument("--config", default=None, help="Optional path to config.json (defaults to AISTUDIO_TTS_CONFIG or ./config.json)")
    p.add_argument("--queue-dir", default=None, help="Root directory for tts_queue/")
    p.add_argument("--output-dir", default=None, help="Default output directory for rendered audio")
    p.add_argument("--poll-ms", type=int, default=300, help="Polling interval in milliseconds (default: 300)")
    p.add_argument("--once", action="store_true", help="Drain current pending/ queue once and exit")
    p.add_argument("--watch", action="store_true", help="Run persistent background polling loop (default)")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_cli(sys.argv[1:] if argv is None else argv)
    cfg_p = Path(args.config) if args.config else None
    daemon = TTSQueueDaemon(
        queue_root=Path(args.queue_dir) if args.queue_dir else None,
        config_path=cfg_p,
        output_root=Path(args.output_dir) if args.output_dir else None,
        poll_interval_sec=max(0.05, args.poll_ms / 1000.0),
    )
    if args.once:
        results = daemon.drain_once()
        print(json.dumps({"ok": True, "processed": len(results), "results": results}, ensure_ascii=False, indent=2))
        return 0
    return daemon.run_forever()


if __name__ == "__main__":
    raise SystemExit(main())
