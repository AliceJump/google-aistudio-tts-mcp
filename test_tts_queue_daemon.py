#!/usr/bin/env python3
"""Comprehensive unit & integration tests for tts_queue_daemon.py and tts_ctl.py."""

from __future__ import annotations

import json
import math
import os
import struct
import sys
import tempfile
import threading
import time
import unittest
import wave
from pathlib import Path
from typing import Any

MCP_DIR = Path(__file__).resolve().parent
if str(MCP_DIR) not in sys.path:
    sys.path.insert(0, str(MCP_DIR))

import tts_ctl  # noqa: E402
from tts_queue_daemon import (  # noqa: E402
    HIGH_RISK_JA_KANJI_HINTS,
    SingleInstanceLock,
    TTSQueueDaemon,
    analyze_audio,
    atomic_write_json,
    load_daemon_settings,
    sanitize_segment_text,
)

TEST_VOICE_ALIASES: dict[str, dict[str, str]] = {
    "heroine": {"key_name": "key1", "voice": "voice_test_primary_01", "label": "Heroine_Main_JP"},
    "heroine_asmr": {"key_name": "key2", "voice": "voice_test_whisper_02", "label": "Heroine_Whisper_JP"},
}

TEST_FAILOVER_PAIRS: dict[tuple[str, str], tuple[str, str]] = {
    ("key1", "voice_test_primary_01"): ("key2", "voice_test_backup_02"),
}

TEST_KANJI_SAFE_FIXES: dict[str, str] = {
    "琥珀": "こはく",
}

MOCK_DISPATCH_CTL_JS = """\
const fs = require('node:fs');
const file = process.argv[3];
const payload = JSON.parse(fs.readFileSync(file, 'utf8'));
const errors = [];
if (typeof payload.message === 'string' && /\\*\\*[^*]+\\*\\*/.test(payload.message)) {
  errors.push('Markdown bold syntax (**) is forbidden in plain IM messages');
}
if (errors.length > 0) {
  process.stdout.write(JSON.stringify({ ok: false, errors, warnings: [] }));
  process.exit(1);
}
process.stdout.write(JSON.stringify({ ok: true, errors: [], warnings: [] }));
"""


def make_sine_wav(
    path: Path,
    *,
    duration_sec: float = 0.8,
    freq_hz: float = 440.0,
    amplitude: float = 0.04,
    sample_rate: int = 24000,
    channels: int = 1,
) -> Path:
    """Create a real valid PCM16 WAV file without external dependencies."""
    path.parent.mkdir(parents=True, exist_ok=True)
    n_frames = int(sample_rate * duration_sec)
    frames = bytearray()
    for i in range(n_frames):
        val = int(max(-32767, min(32767, math.sin(2.0 * math.pi * freq_hz * i / sample_rate) * 32767 * amplitude)))
        if channels == 2:
            frames.extend(struct.pack("<hh", val, val))
        else:
            frames.extend(struct.pack("<h", val))
    with wave.open(str(path), "wb") as wf:
        wf.setnchannels(channels)
        wf.setsampwidth(2)
        wf.setframerate(sample_rate)
        wf.writeframes(bytes(frames))
    return path


class FakeTTSServer:
    def __init__(self, *, amplitude: float = 0.04, fail_once_429_for: set[tuple[str | None, str | None]] | None = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self.amplitude = amplitude
        self.fail_once_429_for = set(fail_once_429_for or ())
        self._failed_once: set[tuple[str | None, str | None]] = set()

    def _tool_status(self) -> dict[str, Any]:
        return {"api_key_configured": True, "active_key": "key1", "keys": [{"name": "key1", "remaining_usd": 9.4}]}

    def _tool_usage(self, _args: dict[str, Any]) -> dict[str, Any]:
        return {"period": "all", "totals": {"period_calls": len(self.calls)}}

    def _tool_list_voices(self, _args: dict[str, Any]) -> dict[str, Any]:
        return {"prebuilt_count": 1, "prebuilt_voices": [{"name": "Despina", "tone": "Smooth"}]}

    def _tool_generate_speech(self, args: dict[str, Any]) -> dict[str, Any]:
        self.calls.append(dict(args))
        pair = (args.get("key_name"), args.get("voice"))
        if pair in self.fail_once_429_for and pair not in self._failed_once:
            self._failed_once.add(pair)
            raise RuntimeError("429 RESOURCE_EXHAUSTED: quota exceeded on key")
        out_p = Path(args["output_path"])
        freq = 330.0 + 70.0 * (len(self.calls) % 5)
        make_sine_wav(out_p, duration_sec=0.7, freq_hz=freq, amplitude=self.amplitude, sample_rate=24000, channels=1)
        k = str(args.get("key_name") or "key1")
        return {
            "output_path": str(out_p),
            "duration_seconds": 0.7,
            "sample_rate_hz": 24000,
            "channels": 1,
            "usage": {
                "key_name": k,
                "cost_usd": 0.002,
                "key_remaining_usd": 9.4 if k == "key1" else 39.8,
            },
        }

    def _tool_generate_dialogue(self, args: dict[str, Any]) -> dict[str, Any]:
        self.calls.append({"dialogue": True, **args})
        out_p = Path(args["output_path"])
        make_sine_wav(out_p, duration_sec=1.0, freq_hz=440.0, amplitude=0.18, sample_rate=24000, channels=1)
        return {
            "output_path": str(out_p),
            "duration_seconds": 1.0,
            "usage": {"key_name": args.get("key_name") or "key1", "cost_usd": 0.003, "key_remaining_usd": 9.39},
        }


def start_mock_sender_thread(
    queue_dirs: list[Path],
    sent_log: Path,
    *,
    voice_delay_sec: float = 0.45,
    stop_event: threading.Event,
    events_log: list[tuple[float, str, str]],
) -> threading.Thread:
    """Simulate sender_daemon consuming queue JSONs and appending to sent.log with realistic voice transcode delay."""

    def _worker() -> None:
        msg_counter = 1000
        while not stop_event.is_set():
            for qd in queue_dirs:
                if not qd.exists():
                    continue
                for f in sorted(qd.glob("*.json")):
                    if f.name.startswith("."):
                        continue
                    try:
                        data = json.loads(f.read_text(encoding="utf-8"))
                    except Exception:
                        continue
                    now = time.monotonic()
                    kind = "VOICE" if "voice" in data else ("FILE" if "upload_file" in data else "TEXT")
                    events_log.append((now, "ENQUEUED_SEEN", f.name))
                    if kind == "VOICE":
                        time.sleep(voice_delay_sec)
                    else:
                        time.sleep(0.05)
                    msg_counter += 1
                    tag = "SENT_VOICE" if kind == "VOICE" else ("SENT_FILE" if kind == "FILE" else "SENT")
                    sent_log.parent.mkdir(parents=True, exist_ok=True)
                    with sent_log.open("a", encoding="utf-8") as fh:
                        fh.write(f"[2026-12-10] {tag} {f.name} -> message_id={msg_counter} status=ok\n")
                    events_log.append((time.monotonic(), tag, f.name))
                    f.unlink(missing_ok=True)
            time.sleep(0.05)

    t = threading.Thread(target=_worker, daemon=True)
    t.start()
    return t


class TestTTSQueueDaemon(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="tts_queue_test_"))
        self.queue_root = self.tmp / "tts_queue"
        self.output_root = self.tmp / "tts_output"
        self.dispatch_main = self.tmp / "dispatch_queue"
        self.dispatch_gbot = self.tmp / "dispatch_queue_group_bot"
        self.qq_runtime = self.tmp / "qq_runtime"
        self.sent_log = self.qq_runtime / "sent.log"
        self.sfx_dir = self.tmp / "sfx_lib"
        self.mock_dispatch_ctl = self.tmp / "mock_dispatch_ctl.cjs"
        self.qq_runtime.mkdir(parents=True, exist_ok=True)
        self.sent_log.write_text("", encoding="utf-8")
        self.mock_dispatch_ctl.write_text(MOCK_DISPATCH_CTL_JS, encoding="utf-8")

    def tearDown(self) -> None:
        import shutil

        shutil.rmtree(self.tmp, ignore_errors=True)

    def _make_daemon(self, srv: FakeTTSServer) -> TTSQueueDaemon:
        return TTSQueueDaemon(
            queue_root=self.queue_root,
            output_root=self.output_root,
            dispatch_main_dir=self.dispatch_main,
            dispatch_group_bot_dir=self.dispatch_gbot,
            qq_runtime_dir=self.qq_runtime,
            dispatch_ctl_path=self.mock_dispatch_ctl,
            sfx_dir=self.sfx_dir,
            default_voice="voice_test_primary_01",
            default_key_name="key1",
            voice_aliases=TEST_VOICE_ALIASES,
            custom_voice_failover_pairs=TEST_FAILOVER_PAIRS,
            kanji_safe_fixes=TEST_KANJI_SAFE_FIXES,
            kanji_high_risk_hints=HIGH_RISK_JA_KANJI_HINTS,
            poll_interval_sec=0.05,
            tts_server=srv,
        )

    def test_1_single_auto_send_safe_asmr_boost_and_sent_log_barrier(self) -> None:
        # Quiet -31dB sine wave (amplitude=0.04) should trigger safe_asmr boost <= 6dB
        srv = FakeTTSServer(amplitude=0.04)
        daemon = self._make_daemon(srv)
        daemon.ensure_dirs()

        stop_ev = threading.Event()
        events: list[tuple[float, str, str]] = []
        t = start_mock_sender_thread(
            [self.dispatch_main],
            self.sent_log,
            voice_delay_sec=0.45,
            stop_event=stop_ev,
            events_log=events,
        )
        try:
            job = {
                "job_id": "single_barrier_01",
                "mode": "single",
                "voice": "heroine",
                "style": "Soft warm Japanese anime whisper, gentle breath.",
                "text": "<whispering> 琥珀だよ…今日もお疲れさまっ♪ </whispering>",
                "dispatch": {
                    "queue": "main",
                    "user_id": "10001",
                    "voice_filename": "voice_single_01.json",
                    "tr_filename": "voice_single_01_tr.json",
                    "translation": "（日语语音翻译：我是琥珀哦……今天也辛苦啦♪）",
                    "wait_receipt_sec": 10.0,
                    "post_send_delay_sec": 0.05,
                },
            }
            atomic_write_json(self.queue_root / "pending" / "single_barrier_01.json", job)
            results = daemon.drain_once()
        finally:
            stop_ev.set()
            t.join(timeout=2.0)

        self.assertEqual(len(results), 1)
        res = results[0]
        self.assertTrue(res["ok"])
        self.assertEqual(res["status"], "done")
        # Verify safe_asmr boost applied (<= 6.0 dB)
        seg = res["segments"][0]
        self.assertGreater(seg["boost_applied_db"], 0.5)
        self.assertLessEqual(seg["boost_applied_db"], 6.0)
        self.assertGreater(seg["mean_volume_db"], seg["raw_mean_volume_db"] + 3.0)
        # Verify closing tag stripped and 琥珀 -> こはく auto-fixed
        self.assertEqual(srv.calls[0]["key_name"], "key1")
        self.assertEqual(srv.calls[0]["voice"], "voice_test_primary_01")
        self.assertIn("こはく", srv.calls[0]["text"])
        self.assertNotIn("琥珀", srv.calls[0]["text"])
        self.assertNotIn("</whispering>", srv.calls[0]["text"])

        # Verify STRICT ordering barrier: translation JSON was only enqueued AFTER SENT_VOICE completed!
        sent_voice_idx = next(i for i, e in enumerate(events) if e[1] == "SENT_VOICE" and e[2] == "voice_single_01.json")
        tr_seen_idx = next(i for i, e in enumerate(events) if e[1] == "ENQUEUED_SEEN" and e[2] == "voice_single_01_tr.json")
        self.assertGreater(tr_seen_idx, sent_voice_idx, f"Translation overtook voice! events={events}")

        rcpts = res["dispatch_result"]["receipts"]
        self.assertEqual(len(rcpts), 2)
        self.assertEqual(rcpts[0]["status"], "ok")
        self.assertEqual(rcpts[1]["status"], "ok")
        self.assertTrue((self.queue_root / "done" / "single_barrier_01.result.json").is_file())

    def test_2_concat_stereo_pan_bgm_stage_retry_cache_and_approve_both(self) -> None:
        srv = FakeTTSServer(amplitude=0.15)
        daemon = self._make_daemon(srv)
        daemon.ensure_dirs()

        bgm_wav = make_sine_wav(self.tmp / "rain_bgm.wav", duration_sec=2.0, freq_hz=180.0, amplitude=0.05, sample_rate=44100, channels=2)

        job = {
            "job_id": "drama_stereo_01",
            "mode": "concat",
            "qc_mode": "stage_for_qc",
            "audio": {
                "gap_ms": 150,
                "vocal_preset": "asmr_dry",
                "bgm": {"path": str(bgm_wav), "gain_db": -16.0, "sidechain_duck": True},
                "sfx_tracks": [{"file": "nonexistent_foley.mp3", "gain": 0.2}],  # should warn & skip!
                "format": "mp3",
                "lead_in_ms": 150,
                "tail_pad_ms": 200,
            },
            "segments": [
                {"idx": 1, "role": "ayaka", "key_name": "key1", "voice": "Despina", "pan": "left", "style": "Mature calm narrator tone.", "text": "<giggle> あらあら…"},
                {"idx": 2, "role": "kohaku", "voice": "heroine", "pan": "center", "style": "Playful bright anime tone.", "text": "<giggle> こはくだよっ♪"},
                {"idx": 3, "role": "shio", "voice": "heroine_asmr", "pan": "sweep_lr", "style": "Close-mic ASMR whisper.", "text": "<whispering> みみのよこだよ…♪"},
            ],
            "dispatch": {
                "queue": "main",
                "user_id": "10001",
                "send_as": "both",
                "translation": "（三人立体声语音剧翻译：测试通过~）",
                "wait_receipt_sec": 10.0,
                "post_send_delay_sec": 0.05,
            },
        }
        atomic_write_json(self.queue_root / "pending" / "drama_stereo_01.json", job)
        res1 = daemon.drain_once()[0]
        self.assertTrue(res1["ok"])
        self.assertEqual(res1["status"], "ready_for_qc")
        self.assertEqual(len(srv.calls), 3)
        out_mp3 = Path(res1["output_audio"])
        self.assertTrue(out_mp3.is_file() and out_mp3.suffix == ".mp3")
        self.assertEqual(res1["final_metrics"]["channels"], 2)
        self.assertTrue(any("sfx_track skipped" in w for w in res1["qc_warnings"]))
        self.assertTrue((self.queue_root / "ready_for_qc" / "drama_stereo_01.result.json").is_file())

        # Partial retry: ONLY segment 2 regenerated; segments 1 & 3 MUST be 0-cost cache hits!
        retry_job = {
            "action": "retry",
            "job_id": "drama_stereo_01",
            "retry_segments": [2],
            "segment_patches": {
                "2": {"text": "<giggle> こはくがやりなおしたよっ♪"}
            },
            "qc_mode": "stage_for_qc",
        }
        atomic_write_json(self.queue_root / "pending" / "retry_drama.json", retry_job)
        res2 = daemon.drain_once()[0]
        self.assertTrue(res2["ok"])
        self.assertEqual(res2["status"], "ready_for_qc")
        self.assertEqual(len(srv.calls), 4, "Only segment 2 should have called TTS API!")
        self.assertTrue(res2["segments"][0]["cache_hit"])
        self.assertFalse(res2["segments"][1]["cache_hit"])
        self.assertTrue(res2["segments"][2]["cache_hit"])
        self.assertEqual(res2["segments"][0]["cost_usd"], 0.0)
        self.assertEqual(res2["segments"][2]["cost_usd"], 0.0)

        # Approve: dispatches BOTH voice + upload_file + translation in order
        stop_ev = threading.Event()
        events: list[tuple[float, str, str]] = []
        t = start_mock_sender_thread(
            [self.dispatch_main],
            self.sent_log,
            voice_delay_sec=0.1,
            stop_event=stop_ev,
            events_log=events,
        )
        try:
            atomic_write_json(self.queue_root / "pending" / "approve_drama.json", {"action": "approve", "job_id": "drama_stereo_01"})
            res3 = daemon.drain_once()[0]
        finally:
            stop_ev.set()
            t.join(timeout=2.0)

        self.assertTrue(res3["ok"])
        self.assertEqual(res3["status"], "done")
        self.assertEqual(len(res3["dispatch_result"]["receipts"]), 3)  # voice + upload_file + translation
        self.assertFalse((self.queue_root / "ready_for_qc" / "drama_stereo_01.result.json").exists())
        self.assertTrue((self.queue_root / "done" / "drama_stereo_01.result.json").is_file())

    def test_3_batch_group_bot_and_security_guardrails(self) -> None:
        srv = FakeTTSServer(amplitude=0.16)
        daemon = self._make_daemon(srv)
        daemon.ensure_dirs()

        # 1. group_bot private MUST be hard-rejected
        bad_gbot = {
            "job_id": "bad_gbot_private",
            "mode": "single",
            "voice": "heroine",
            "style": "Playful tone.",
            "text": "テスト",
            "dispatch": {"queue": "group_bot", "user_id": "10001", "translation": "hi"},
        }
        errs, _ = daemon.validate_job_schema(bad_gbot)
        self.assertTrue(any("group_bot" in e for e in errs))

        # 2. Empty style & 3.8 text_normalization rejected
        errs2, _ = daemon.validate_job_schema({"mode": "single", "text": "hello", "text_normalization": "AUTO"})
        self.assertTrue(any("style" in e for e in errs2))
        self.assertTrue(any("text_normalization" in e for e in errs2))

        # 3. Markdown in translation MUST be blocked by dispatch_ctl validator BEFORE enqueuing audio!
        bad_md_job = {
            "job_id": "bad_md_01",
            "mode": "single",
            "qc_mode": "auto_send",
            "voice": "heroine",
            "style": "Playful tone.",
            "text": "テスト",
            "dispatch": {
                "queue": "group_bot",
                "group_id": "20001",
                "translation": "包含**粗体Markdown**的非法文本",
                "wait_receipt_sec": 0,
            },
        }
        atomic_write_json(self.queue_root / "pending" / "bad_md_01.json", bad_md_job)
        md_res = daemon.drain_once()[0]
        self.assertFalse(md_res["ok"])
        self.assertIn("dispatch_ctl validate rejected", md_res["error"])
        self.assertEqual(list(self.dispatch_gbot.glob("*.json")), [], "Must NOT enqueue voice if translation fails validation!")

        # 4. Valid batch job into group_bot with post_messages[]
        stop_ev = threading.Event()
        events: list[tuple[float, str, str]] = []
        t = start_mock_sender_thread(
            [self.dispatch_gbot],
            self.sent_log,
            voice_delay_sec=0.1,
            stop_event=stop_ev,
            events_log=events,
        )
        try:
            batch_job = {
                "job_id": "batch_gbot_01",
                "mode": "batch",
                "qc_mode": "auto_send",
                "segments": [
                    {"idx": 1, "voice": "heroine", "style": "Cheerful tone.", "text": "いちばん！"},
                    {"idx": 2, "voice": "heroine_asmr", "style": "Soft whisper.", "text": "にばん…"},
                ],
                "dispatch": {
                    "queue": "group_bot",
                    "group_id": "20001",
                    "at_users": ["10002"],
                    "reply_id": "123456",
                    "translation": "两条试听语音发送完成~",
                    "post_messages": ["补充说明一条~"],
                    "wait_receipt_sec": 10.0,
                    "post_send_delay_sec": 0.05,
                },
            }
            atomic_write_json(self.queue_root / "pending" / "batch_gbot_01.json", batch_job)
            b_res = daemon.drain_once()[0]
        finally:
            stop_ev.set()
            t.join(timeout=2.0)

        self.assertTrue(b_res["ok"])
        self.assertEqual(len(b_res["output_audios"]), 2)
        self.assertEqual(len(b_res["dispatch_result"]["receipts"]), 4)  # 2 voices + translation + 1 post_message

    def test_4_kanji_modes_and_paired_429_failover(self) -> None:
        # Kanji modes: safe vs aggressive vs off
        t_safe, w_safe = sanitize_segment_text(
            "琥珀の顎の下と耳元",
            language_code="ja-JP",
            auto_fix_kana="safe",
            kanji_safe_fixes=TEST_KANJI_SAFE_FIXES,
            kanji_high_risk_hints=HIGH_RISK_JA_KANJI_HINTS,
        )
        self.assertIn("こはく", t_safe)
        self.assertIn("顎の下", t_safe)
        self.assertTrue(any("顎の下" in w for w in w_safe))
        self.assertTrue(any("耳元" in w for w in w_safe))

        t_agg, _ = sanitize_segment_text(
            "琥珀の顎の下と耳元",
            language_code="ja-JP",
            auto_fix_kana="aggressive",
            kanji_safe_fixes=TEST_KANJI_SAFE_FIXES,
            kanji_high_risk_hints=HIGH_RISK_JA_KANJI_HINTS,
        )
        self.assertIn("こはく", t_agg)
        self.assertIn("あごのした", t_agg)
        self.assertIn("みみもと", t_agg)

        # Paired custom voice 429 failover: key1/voice_test_primary_01 -> key2/voice_test_backup_02
        srv = FakeTTSServer(amplitude=0.15, fail_once_429_for={("key1", "voice_test_primary_01")})
        daemon = self._make_daemon(srv)
        daemon.ensure_dirs()
        job = {
            "job_id": "failover_429_01",
            "mode": "single",
            "voice": "heroine",
            "style": "Cheerful Japanese anime tone.",
            "text": "こんにちは！",
        }
        atomic_write_json(self.queue_root / "pending" / "failover_429_01.json", job)
        res = daemon.drain_once()[0]
        self.assertTrue(res["ok"])
        self.assertEqual(len(srv.calls), 2)
        self.assertEqual((srv.calls[0]["key_name"], srv.calls[0]["voice"]), ("key1", "voice_test_primary_01"))
        self.assertEqual((srv.calls[1]["key_name"], srv.calls[1]["voice"]), ("key2", "voice_test_backup_02"))

    def test_5_single_instance_mutex_crash_recovery_and_cli(self) -> None:
        lock1 = SingleInstanceLock(self.queue_root)
        lock2 = SingleInstanceLock(self.queue_root)
        self.assertTrue(lock1.acquire())
        try:
            self.assertFalse(lock2.acquire(), "Second instance must be blocked by named mutex!")
        finally:
            lock1.release()
        self.assertTrue(lock2.acquire(), "After release, new instance must acquire mutex!")
        lock2.release()

        # Crash recovery from processing/
        srv = FakeTTSServer(amplitude=0.15)
        daemon = self._make_daemon(srv)
        daemon.ensure_dirs()
        atomic_write_json(
            self.queue_root / "processing" / "orphaned_01.json",
            {"job_id": "orphaned_01", "mode": "single", "voice": "heroine", "style": "Bright tone.", "text": "こはく！"},
        )
        res_list = daemon.drain_once()
        self.assertEqual(len(res_list), 1)
        self.assertTrue(res_list[0]["ok"])
        self.assertTrue((self.queue_root / "done" / "orphaned_01.result.json").is_file())

        # tts_ctl.py CLI validate + submit + list + inspect
        draft = self.tmp / "cli_draft.json"
        atomic_write_json(draft, {"job_id": "cli_test_01", "mode": "single", "voice": "Leda", "style": "Bright tone.", "text": "こんにちは！"})
        self.assertEqual(tts_ctl.main(["--queue-dir", str(self.queue_root), "validate", str(draft)]), 0)
        self.assertEqual(tts_ctl.main(["--queue-dir", str(self.queue_root), "submit", str(draft)]), 0)
        self.assertTrue((self.queue_root / "pending" / "cli_test_01.json").is_file())
        self.assertEqual(tts_ctl.main(["--queue-dir", str(self.queue_root), "list"]), 0)
        self.assertEqual(tts_ctl.main(["--queue-dir", str(self.queue_root), "inspect", "orphaned_01"]), 0)

    def test_6_review_fixes_wait_freshness_post_dsp_boost_action_failure_and_sent_boundary(self) -> None:
        # 1. Post-DSP safe_asmr compensation when asmr_dry + pan drops loudness below -26.5dB
        from tts_queue_daemon import DEFAULT_SAFE_ASMR_NORMALIZE, parse_pan_spec, process_segment_audio

        raw_p = make_sine_wav(self.tmp / "mid_raw.wav", duration_sec=0.8, freq_hz=440.0, amplitude=0.07, sample_rate=24000, channels=1)
        proc_p = self.tmp / "mid_proc.wav"
        stats = process_segment_audio(
            raw_p,
            proc_p,
            target_sample_rate=44100,
            target_channels=2,
            normalize_cfg=dict(DEFAULT_SAFE_ASMR_NORMALIZE),
            pan_spec=parse_pan_spec("left"),
            vocal_preset="asmr_dry",
        )
        self.assertGreater(stats["mean_volume_db"], -27.0, f"Post-DSP loudness dropped too low: {stats}")

        # 2. Failed retry action MUST NOT overwrite original failed/{job_id}.json
        srv = FakeTTSServer(amplitude=0.15)
        daemon = self._make_daemon(srv)
        daemon.ensure_dirs()
        orig_failed_spec = {"job_id": "keep_orig_01", "mode": "concat", "segments": [{"idx": 1, "text": "keep", "style": "ok"}]}
        atomic_write_json(self.queue_root / "failed" / "keep_orig_01.json", orig_failed_spec)
        atomic_write_json(
            self.queue_root / "pending" / "retry_bad_01.json",
            {"action": "retry", "job_id": "keep_orig_01", "segment_patches": {"1": {"text": ""}}},
        )
        fail_res = daemon.drain_once()[0]
        self.assertFalse(fail_res["ok"])
        preserved = json.loads((self.queue_root / "failed" / "keep_orig_01.json").read_text(encoding="utf-8"))
        self.assertEqual(preserved["segments"][0]["text"], "keep", "Original failed spec was overwritten!")
        self.assertTrue((self.queue_root / "failed" / "retry_bad_01.action.failed.json").is_file())
        self.assertTrue((self.queue_root / "failed" / "retry_bad_01.action.error.json").is_file())

        # 3. _wait_for_job ignores stale ready_for_qc result while pending action file still exists
        stale_res = self.queue_root / "ready_for_qc" / "wait_test_01.result.json"
        atomic_write_json(stale_res, {"ok": True, "version": "stale"})
        old_time = time.time() - 5.0
        os.utime(stale_res, (old_time, old_time))
        pending_action = self.queue_root / "pending" / "retry_wait_test_01.json"
        atomic_write_json(pending_action, {"action": "retry", "job_id": "wait_test_01"})
        min_mtime = time.time() - 0.01

        def _finish_later() -> None:
            time.sleep(0.25)
            pending_action.unlink(missing_ok=True)
            atomic_write_json(stale_res, {"ok": True, "version": "fresh"})

        th = threading.Thread(target=_finish_later, daemon=True)
        th.start()
        waited = tts_ctl._wait_for_job(
            self.queue_root,
            "wait_test_01",
            3.0,
            min_mtime=min_mtime,
            submitted_file=pending_action,
        )
        th.join(timeout=2.0)
        self.assertEqual(waited["bucket"], "ready_for_qc")
        self.assertEqual(waited["result"]["version"], "fresh")

        # 4. _poll_sent_receipt boundary match prevents voice_1.json matching voice_10.json, and detects status=failed
        self.sent_log.write_text("", encoding="utf-8")
        offsets = daemon._snapshot_sent_logs()
        with self.sent_log.open("a", encoding="utf-8") as fh:
            fh.write("[2026-12-10] SENT_VOICE voice_10.json -> message_id=9001 status=ok\n")
            fh.write("[2026-12-10] SENT_VOICE voice_1.json -> message_id=9002 status=failed\n")
        rcpt = daemon._poll_sent_receipt("voice_1.json", self.dispatch_main, offsets, timeout_sec=1.0)
        self.assertEqual(rcpt["message_id"], "9002")
        self.assertEqual(rcpt["status"], "failed")

    def test_7_config_driven_daemon_settings(self) -> None:
        cfg_file = self.tmp / "custom_config.json"
        atomic_write_json(
            cfg_file,
            {
                "active_key": "key2",
                "default_voice": "Zephyr",
                "output_dir": str(self.tmp / "top_out"),
                "queue_daemon": {
                    "queue_dir": str(self.tmp / "custom_q"),
                    "output_dir": str(self.tmp / "custom_out"),
                    "default_voice": "voice_cfg_default_01",
                    "default_key_name": "key1",
                    "voice_aliases": {
                        "custom_lead": {"key_name": "key1", "voice": "voice_cfg_default_01", "label": "Lead_JP"}
                    },
                    "custom_voice_failover_pairs": [
                        {
                            "from_key": "key1",
                            "from_voice": "voice_cfg_default_01",
                            "to_key": "key2",
                            "to_voice": "voice_cfg_backup_02",
                        }
                    ],
                    "kanji_safe_fixes": {"蒼": "あおい"},
                },
            },
        )
        loaded = load_daemon_settings(cfg_file)
        self.assertEqual(loaded["queue_root"], self.tmp / "custom_q")
        self.assertEqual(loaded["output_root"], self.tmp / "custom_out")
        self.assertEqual(loaded["default_voice"], "voice_cfg_default_01")
        self.assertEqual(loaded["voice_aliases"]["custom_lead"]["voice"], "voice_cfg_default_01")
        self.assertEqual(
            loaded["custom_voice_failover_pairs"][("key1", "voice_cfg_default_01")],
            ("key2", "voice_cfg_backup_02"),
        )
        self.assertEqual(loaded["kanji_safe_fixes"]["蒼"], "あおい")

    def test_8_phase1_async_notify_outbox_coalesce_busy_dedup_circuit_breaker(self) -> None:
        from tts_queue_daemon import NotifyOutboxWorker, normalize_notify_config

        # 1. Config normalization & UUID validation
        conv_uuid = "30ffb898-df5c-4e06-affd-d589699eb2be"
        cfg = normalize_notify_config(conv_uuid)
        assert cfg is not None
        self.assertEqual(cfg["conversation_id"], conv_uuid)
        self.assertEqual(cfg["events"], ["ready_for_qc", "done", "failed"])
        with self.assertRaises(ValueError):
            normalize_notify_config({"conversation_id": "not-a-uuid"})

        # 2. Controlled virtual clock + mock sender testing coalesce, busy deferral, dedup, and 0% quota circuit breaker
        clock = [1_700_000_000_000]
        sent_batches: list[dict[str, Any]] = []
        mode_queue = ["busy", "ok", "quota"]

        def fake_sender(ttype: str, tkey: str, items: list[dict[str, Any]], meta: dict[str, Any]) -> dict[str, Any]:
            behavior = mode_queue.pop(0) if mode_queue else "ok"
            if behavior == "busy":
                return {"ok": False, "deferred": True, "busy": True, "reason": "session_busy"}
            if behavior == "quota":
                return {"ok": False, "deferred": True, "quota_blocked": True, "reason": "quota_exhausted", "resetAtMs": clock[0] + 45_000}
            sent_batches.append({"ttype": ttype, "tkey": tkey, "items": items, "message": meta["message"]})
            return {"ok": True, "modelLabel": "TestModel"}

        srv = FakeTTSServer(amplitude=0.15)
        daemon = TTSQueueDaemon(
            queue_root=self.queue_root,
            output_root=self.output_root,
            dispatch_main_dir=self.dispatch_main,
            dispatch_group_bot_dir=self.dispatch_gbot,
            qq_runtime_dir=self.qq_runtime,
            sfx_dir=self.sfx_dir,
            tts_server=srv,
            notify_sender=fake_sender,
        )
        daemon.notifier._now_ms = lambda: clock[0]
        daemon.ensure_dirs()

        # Enqueue 2 rapid jobs within 200ms -> should coalesce into 1 notification after 800ms window!
        j1 = {"job_id": "notify_j1", "mode": "single", "qc_mode": "stage_for_qc", "voice": "Leda", "style": "Soft tone.", "text": "いち", "notify": {"conversation_id": conv_uuid, "coalesce_ms": 800}}
        j2 = {"job_id": "notify_j2", "mode": "single", "qc_mode": "stage_for_qc", "voice": "Leda", "style": "Soft tone.", "text": "に", "notify": {"conversation_id": conv_uuid, "coalesce_ms": 800}}
        atomic_write_json(self.queue_root / "pending" / "notify_j1.json", j1)
        daemon.process_file(self.queue_root / "pending" / "notify_j1.json")
        clock[0] += 200
        atomic_write_json(self.queue_root / "pending" / "notify_j2.json", j2)
        daemon.process_file(self.queue_root / "pending" / "notify_j2.json")

        # Within coalesce window -> should hold!
        out_hold = daemon.notifier.flush_once(ignore_coalesce=False)
        self.assertEqual(out_hold[0]["action"], "coalescing")
        self.assertEqual(len(sent_batches), 0)

        # Past coalesce window -> 1st attempt sees session_busy (defers without burning retries!)
        clock[0] += 900
        out_busy = daemon.notifier.flush_once(ignore_coalesce=False)
        self.assertEqual(out_busy[0]["action"], "deferred_busy")
        self.assertEqual(len(sent_batches), 0)

        # Advance past busy_retry_sec (1.5s) -> delivers BOTH jobs coalesced into 1 single message!
        clock[0] += 1600
        out_ok = daemon.notifier.flush_once(ignore_coalesce=False)
        self.assertEqual(out_ok[0]["action"], "delivered")
        self.assertEqual(out_ok[0]["count"], 2)
        self.assertEqual(len(sent_batches), 1)
        self.assertIn("共2条", sent_batches[0]["message"])
        self.assertIn("notify_j1", sent_batches[0]["message"])
        self.assertIn("notify_j2", sent_batches[0]["message"])

        # Idempotent dedup: re-enqueuing exact same payload is skipped!
        res_j1 = json.loads((self.queue_root / "ready_for_qc" / "notify_j1.result.json").read_text(encoding="utf-8"))
        enq_dup = daemon.notifier.enqueue(
            cfg,
            {"job_id": "notify_j1", "event": "ready_for_qc", "completed_at": res_j1["completed_at"]},
        )
        self.assertEqual(enq_dup, [], "Duplicate (target, job_id, event, completed_at) must be dedup-skipped!")

        # Quota circuit breaker: 3rd attempt hits quota_blocked -> opens circuit & suppresses spam during cooldown
        daemon.notifier.enqueue(cfg, {"job_id": "notify_j3", "event": "failed", "error": "boom", "failed_at": "2026-12-13T00:00:00Z"})
        clock[0] += 1000
        out_cb = daemon.notifier.flush_once(ignore_coalesce=False)
        self.assertEqual(out_cb[0]["action"], "circuit_breaker_open")
        clock[0] += 5000
        out_still_open = daemon.notifier.flush_once(ignore_coalesce=False)
        self.assertEqual(out_still_open[0]["action"], "circuit_open")

    def test_9_phase2_binaural_360_target_mean_tame_clicks_and_se_cocoon(self) -> None:
        # Prepare a fake TTS server that returns VERY different loudness per segment (loud -12dB vs quiet -31dB!)
        class VariableLoudnessTTSServer(FakeTTSServer):
            def _tool_generate_speech(self, args: dict[str, Any]) -> dict[str, Any]:
                self.calls.append(dict(args))
                out_p = Path(args["output_path"])
                # Alternate loud (0.35 ~ -12dB) and quiet (0.04 ~ -31dB)
                amp = 0.35 if (len(self.calls) % 2 == 1) else 0.04
                make_sine_wav(out_p, duration_sec=2.2, freq_hz=360.0 + 40.0 * len(self.calls), amplitude=amp, sample_rate=24000, channels=1)
                return {
                    "output_path": str(out_p),
                    "duration_seconds": 2.2,
                    "sample_rate_hz": 24000,
                    "channels": 1,
                    "usage": {"key_name": args.get("key_name") or "key1", "cost_usd": 0.002, "key_remaining_usd": 9.0},
                }

        srv = VariableLoudnessTTSServer()
        daemon = self._make_daemon(srv)
        daemon.ensure_dirs()

        breath_stem = make_sine_wav(self.tmp / "se_breath_a.wav", duration_sec=6.0, freq_hz=220.0, amplitude=0.06, sample_rate=44100, channels=1)
        wet_stem = make_sine_wav(self.tmp / "se_wet.wav", duration_sec=5.0, freq_hz=480.0, amplitude=0.12, sample_rate=44100, channels=1)

        job = {
            "job_id": "binaural_360_test_01",
            "mode": "concat",
            "qc_mode": "stage_for_qc",
            "audio": {
                "format": "mp3",
                "sample_rate": 44100,
                "gap_ms": 250,
                "pan_profile": "binaural_360",
                "vocal_preset": "whisper_clean",
                "tame_clicks": True,
                "normalize": {
                    "mode": "target_mean",
                    "target_mean_db": -27.5,
                    "max_boost_db": 6.0,
                    "max_cut_db": 18.0,
                },
                "se_stems": {
                    "breath_a": {"path": str(breath_stem), "highpass_hz": 120, "lowpass_hz": 7200, "tame_limit": 0.18, "target_mean_db": -41.0, "role": "breath"},
                    "breath_tts": {"tts": {"voice": "Achernar", "style": "Soft breath only.", "text": "<breath>"}, "target_mean_db": -41.5, "role": "breath"},
                    "wet": {"path": str(wet_stem), "highpass_hz": 180, "lowpass_hz": 2800, "target_mean_db": -42.5, "role": "wet"},
                    "missing_optional": {"path": str(self.tmp / "does_not_exist.wav"), "role": "breath"},
                },
                "se_cocoon": {
                    "mode": "auto_opposite",
                    "breath_stems": ["breath_a", "breath_tts"],
                    "wet_stem": "wet",
                    "layers_per_turn": 2,
                    "include_wet_on": ["l", "ml", "mr"],
                    "breath_gain_db": -1.0,
                    "wet_gain_db": -1.5,
                },
            },
            "segments": [
                {"idx": 1, "role": "lead", "voice": "Leda", "pan": "C", "style": "Soft whisper.", "text": "<whispering> まんなか"},
                {"idx": 2, "role": "left_ear", "voice": "Achernar", "pan": "L", "style": "Soft whisper.", "text": "<whispering> ひだり"},
                {"idx": 3, "role": "mid_right", "voice": "Despina", "pan": "MR", "style": "Soft whisper.", "text": "<whispering> みぎうしろ", "se_layers": [{"stem": "breath_a", "pan": "L", "trim_start": 0.2, "duration": 1.2, "offset_sec": 0.3, "gain_db": -1.5}]},
            ],
        }
        atomic_write_json(self.queue_root / "pending" / "binaural_360_test_01.json", job)
        res = daemon.drain_once()[0]

        self.assertTrue(res["ok"], f"Binaural 360 job failed: {res}")
        self.assertEqual(res["status"], "ready_for_qc")
        # 1. Verify bidirectional target_mean leveling pulled loud (-12dB) and quiet (-31dB) close together!
        seg1_mean = res["segments"][0]["mean_volume_db"]
        seg2_mean = res["segments"][1]["mean_volume_db"]
        self.assertLess(abs(seg1_mean - seg2_mean), 3.0, f"Loud/quiet segments not leveled: seg1={seg1_mean}, seg2={seg2_mean}")
        self.assertLess(res["segments"][0]["boost_applied_db"], -5.0, "Loud segment should have been attenuated")
        self.assertGreater(res["segments"][1]["boost_applied_db"], 2.0, "Quiet segment should have been boosted")

        # 2. Verify stereo 44100Hz mp3 + -filter_complex_script + SE cocoon + missing stem graceful warning
        out_mp3 = Path(res["output_audio"])
        self.assertTrue(out_mp3.is_file() and out_mp3.suffix == ".mp3")
        self.assertEqual(res["final_metrics"]["channels"], 2)
        self.assertEqual(res["final_metrics"]["sample_rate_hz"], 44100)
        bt = res["binaural_timeline"]
        self.assertTrue(Path(bt["filter_script"]).is_file())
        self.assertEqual(len(bt["timeline"]), 3)
        self.assertGreaterEqual(bt["se_event_count"], 4)
        self.assertTrue(any("missing_optional" in w for w in res["qc_warnings"]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
