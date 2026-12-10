#!/usr/bin/env python3
"""Unit tests for google-aistudio-tts-mcp server.py (zero API quota)."""

from __future__ import annotations

import base64
import json
import math
import os
import struct
import subprocess
import tempfile
import unittest
import wave
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from google.genai import types

import server


def _fake_audio_response(
    pcm_bytes: bytes | None = None,
    usage_metadata: Any = None,
) -> SimpleNamespace:
    if pcm_bytes is None:
        # 0.4s 440Hz sine wave at 24kHz mono 16-bit PCM (realistic signal for ffmpeg rubberband tests)
        n = 9600
        samples = [int(12000 * math.sin(2.0 * math.pi * 440.0 * i / 24000.0)) for i in range(n)]
        pcm_bytes = struct.pack(f"<{n}h", *samples)
    part = SimpleNamespace(
        inline_data=SimpleNamespace(data=pcm_bytes, mime_type="audio/L16;rate=24000")
    )
    return SimpleNamespace(
        candidates=[SimpleNamespace(content=SimpleNamespace(parts=[part]))],
        usage_metadata=usage_metadata,
    )


class GoogleAiStudioTtsServerTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp_ctx = tempfile.TemporaryDirectory()
        self._tmp_dir = Path(self._tmp_ctx.name)
        self._orig_usage_log = server.USAGE_LOG_PATH
        self._orig_config_path = server.CONFIG_PATH
        server.USAGE_LOG_PATH = self._tmp_dir / "test_usage_log.jsonl"
        server.CONFIG_PATH = self._tmp_dir / "test_config.json"
        self._env_patch = patch.dict(
            os.environ,
            {"GEMINI_API_KEY": "", "GOOGLE_API_KEY": "", "AISTUDIO_TTS_USAGE_LOG": ""},
            clear=False,
        )
        self._env_patch.start()

    def tearDown(self) -> None:
        self._env_patch.stop()
        server.USAGE_LOG_PATH = self._orig_usage_log
        server.CONFIG_PATH = self._orig_config_path
        self._tmp_ctx.cleanup()

    def test_01_defaults_safety_and_tool_registry(self) -> None:
        self.assertEqual(server.DEFAULT_VOICE, "Leda")
        self.assertEqual(len(server.DEFAULT_SAFETY_SETTINGS), 5)
        for setting in server.DEFAULT_SAFETY_SETTINGS:
            self.assertEqual(setting.threshold, types.HarmBlockThreshold.OFF)

        resp = server._handle({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
        tool_map = {t["name"]: t for t in resp["result"]["tools"]}
        expected_tools = {
            "tts_status",
            "tts_usage",
            "tts_switch_key",
            "tts_list_models",
            "tts_list_voices",
            "tts_create_voice",
            "tts_clone_voice",
            "tts_delete_voice",
            "tts_generate_speech",
            "tts_generate_dialogue",
        }
        self.assertEqual(set(tool_map.keys()), expected_tools)
        self.assertIn("gemini-3.1-flash-tts-preview", tool_map["tts_generate_speech"]["description"])
        self.assertIn("2 speakers", tool_map["tts_generate_dialogue"]["description"])
        for tname in ("tts_generate_speech", "tts_generate_dialogue"):
            props = tool_map[tname]["inputSchema"]["properties"]
            ps_schema = props["pitch_shift"]
            self.assertEqual(ps_schema["minimum"], 0.5)
            self.assertEqual(ps_schema["maximum"], 2.0)
            self.assertEqual(ps_schema["default"], 1.0)
            self.assertIn("1.10", ps_schema["description"])
            self.assertIn("key_name", props)
            self.assertIn("ignore_budget", props)

    def test_02_list_voices_flat_kwargs_and_rich_fields(self) -> None:
        captured: dict = {}

        class FakeVoices:
            def list(self, **kwargs):
                captured.update(kwargs)
                return SimpleNamespace(
                    voices=[
                        SimpleNamespace(
                            id="ja-JP-Library-A",
                            display_name="Sakura",
                            type="prebuilt",
                            gender="female",
                            pitch="high",
                            persona="Sweet, Youthful",
                            accent="Tokyo",
                            context="Conversational",
                            description="Bright Japanese female voice",
                            language_code="ja-JP",
                            region_code="JP",
                            model=None,
                            expire_time=None,
                            prompted=None,
                        )
                    ],
                    next_page_token="tok_next_2",
                )

        fake_client = SimpleNamespace(voices=FakeVoices())
        with patch.object(server, "_make_client", return_value=fake_client):
            res = server._tool_list_voices({
                "include_library": True,
                "search": "Sakura",
                "language_code": "ja-JP",
                "gender": "female",
                "pitch": "high",
                "voice_type": "prebuilt",
                "limit": 25,
            })

        self.assertNotIn("config", captured)
        self.assertEqual(captured["search"], "Sakura")
        self.assertEqual(captured["language_code"], ["ja-JP"])
        self.assertEqual(captured["gender"], ["female"])
        self.assertEqual(captured["pitch"], ["high"])
        self.assertEqual(captured["type_"], ["prebuilt"])
        self.assertEqual(captured["page_size"], 25)
        self.assertEqual(res["library_count"], 1)
        self.assertEqual(res["next_page_token"], "tok_next_2")
        v0 = res["library_voices"][0]
        self.assertEqual(v0["id"], "ja-JP-Library-A")
        self.assertEqual(v0["pitch"], "high")
        self.assertEqual(v0["persona"], "Sweet, Youthful")
        self.assertEqual(v0["accent"], "Tokyo")
        self.assertEqual(v0["type"], "prebuilt")

    def test_03_create_and_delete_voice(self) -> None:
        captured_create: dict = {}
        captured_delete: dict = {}
        sample_pcm_b64 = base64.b64encode(b"\x01\x00" * 1200).decode("ascii")

        class FakeVoices:
            def create(self, **kwargs):
                captured_create.update(kwargs)
                return SimpleNamespace(
                    id="voice_anime_ja_01",
                    display_name="Anime Bright JP",
                    type="prompted",
                    gender="female",
                    pitch="high",
                    language_code="ja-JP",
                    region_code="JP",
                    accent="Tokyo",
                    model="gemini-3.8-voice-design",
                    expire_time=datetime(2027, 12, 6, 0, 0, tzinfo=timezone.utc),
                    prompted=SimpleNamespace(input="Bright youthful Japanese anime voice", base_voice="Leda"),
                    sample_audio=SimpleNamespace(data=sample_pcm_b64, mime_type="audio/L16;rate=24000"),
                )

            def delete(self, **kwargs):
                captured_delete.update(kwargs)
                return SimpleNamespace()

        fake_client = SimpleNamespace(voices=FakeVoices())
        with tempfile.TemporaryDirectory() as td:
            with patch.object(server, "_load_config", return_value={"output_dir": td}), \
                 patch.object(server, "_make_client", return_value=fake_client):
                created = server._tool_create_voice({
                    "prompt": "Bright youthful Japanese anime voice",
                    "base_voice": "voices/Leda",
                    "display_name": "Anime Bright JP",
                    "language_code": "ja-JP",
                    "gender": "female",
                    "pitch": "high",
                    "accent": "Tokyo",
                })
                self.assertEqual(captured_create["store"], True)
                self.assertEqual(captured_create["voice"]["type"], "prompted")
                self.assertEqual(captured_create["voice"]["prompted"]["base_voice"], "Leda")
                self.assertEqual(created["id"], "voice_anime_ja_01")
                self.assertEqual(created["has_sample_audio"], True)
                sample_path = Path(created["sample_audio_file"]["output_path"])
                self.assertTrue(sample_path.exists())
                self.assertEqual(created["sample_audio_file"]["sample_rate_hz"], 24000)

                deleted = server._tool_delete_voice({"voice_id": "voices/voice_anime_ja_01"})
                self.assertEqual(captured_delete["id"], "voice_anime_ja_01")
                self.assertEqual(deleted, {"deleted": True, "voice_id": "voice_anime_ja_01"})

    def test_04_generate_speech_38_omit_voice_and_text_normalization(self) -> None:
        calls: list[dict] = []

        class FakeModels:
            def generate_content(self, **kwargs):
                calls.append(kwargs)
                return _fake_audio_response()

        fake_client = SimpleNamespace(models=FakeModels())
        with tempfile.TemporaryDirectory() as td:
            with patch.object(server, "_load_config", return_value={"output_dir": td}), \
                 patch.object(server, "_make_client", return_value=fake_client):
                # (A) Default voice -> Leda + voice_config.voice + speech_metadata.style + text_normalization
                res1 = server._tool_generate_speech({
                    "text": "<whispering> おやすみ、だいすき♡",
                    "style": "soft breathy whisper",
                    "text_normalization": "DISABLED",
                })
                self.assertEqual(res1["voice"], "Leda")
                self.assertEqual(res1["voice_omitted"], False)
                self.assertEqual(res1["text_normalization"], "DISABLED")
                cfg1 = calls[0]["config"]
                self.assertEqual(cfg1.speech_config.voice_config.voice, "Leda")
                self.assertEqual(cfg1.speech_config.text_normalization, types.TextNormalization.DISABLED)
                self.assertEqual(calls[0]["contents"][0]["parts"][0]["speech_metadata"], {"style": "soft breathy whisper"})

                # (B) omit_voice=True -> voice_config is None
                res2 = server._tool_generate_speech({
                    "text": "テスト",
                    "omit_voice": True,
                })
                self.assertIsNone(res2["voice"])
                self.assertEqual(res2["voice_omitted"], True)
                self.assertIsNone(calls[1]["config"].speech_config.voice_config)

                # (C) voice="none" -> also omits voice_config
                res3 = server._tool_generate_speech({
                    "text": "テスト2",
                    "voice": "none",
                })
                self.assertIsNone(res3["voice"])
                self.assertEqual(res3["voice_omitted"], True)
                self.assertIsNone(calls[2]["config"].speech_config.voice_config)

                # (D) Custom voice ID with voices/ prefix normalized cleanly
                server._tool_generate_speech({
                    "text": "テスト3",
                    "voice": "voices/voice_custom_999",
                })
                self.assertEqual(calls[3]["config"].speech_config.voice_config.voice, "voice_custom_999")

    def test_05_legacy_model_prompt_wrapping_and_transcript_passthrough(self) -> None:
        calls: list[dict] = []

        class FakeModels:
            def generate_content(self, **kwargs):
                calls.append(kwargs)
                return _fake_audio_response()

        fake_client = SimpleNamespace(models=FakeModels())
        with tempfile.TemporaryDirectory() as td:
            with patch.object(server, "_load_config", return_value={"output_dir": td}), \
                 patch.object(server, "_make_client", return_value=fake_client):
                # (A) Plain style on 3.1-preview wraps safely with #### TRANSCRIPT
                server._tool_generate_speech({
                    "model": "gemini-3.1-flash-tts-preview",
                    "voice": "Leda",
                    "style": "cute anime imouto whisper",
                    "text": "[whispers] おやすみ〜",
                })
                self.assertEqual(
                    calls[0]["contents"],
                    "Synthesize speech in this style (cute anime imouto whisper). Speak ONLY the transcript below.\n#### TRANSCRIPT\n[whispers] おやすみ〜",
                )
                self.assertEqual(
                    calls[0]["config"].speech_config.voice_config.prebuilt_voice_config.voice_name,
                    "Leda",
                )

                # (B) Full director script containing #### TRANSCRIPT passes through untouched
                full_script = "# AUDIO PROFILE\nAnime girl\n#### TRANSCRIPT\n[giggles] やったー！"
                server._tool_generate_speech({
                    "model": "gemini-3.1-flash-tts-preview",
                    "style": "ignored when full script given",
                    "text": full_script,
                })
                self.assertEqual(calls[1]["contents"], full_script)

    def test_06_dialogue_supports_text_normalization(self) -> None:
        calls: list[dict] = []

        class FakeModels:
            def generate_content(self, **kwargs):
                calls.append(kwargs)
                return _fake_audio_response()

        fake_client = SimpleNamespace(models=FakeModels())
        with tempfile.TemporaryDirectory() as td:
            with patch.object(server, "_load_config", return_value={"output_dir": td}), \
                 patch.object(server, "_make_client", return_value=fake_client):
                res = server._tool_generate_dialogue({
                    "speakers": [{"name": "A", "voice": "Leda"}, {"name": "B", "voice": "Zephyr"}],
                    "turns": [{"speaker": "A", "text": "やっほー！", "style": "cheerful"}],
                    "text_normalization": "AUTO",
                })
                self.assertEqual(res["text_normalization"], "AUTO")
                cfg = calls[0]["config"]
                self.assertEqual(cfg.speech_config.text_normalization, types.TextNormalization.AUTO)
                self.assertEqual(
                    cfg.speech_config.multi_speaker_voice_config.speaker_voice_configs[0].voice_config.prebuilt_voice_config.voice_name,
                    "Leda",
                )

    def test_07_pitch_shift_validation_and_fail_fast(self) -> None:
        self.assertIsNone(server._parse_pitch_shift(None))
        self.assertIsNone(server._parse_pitch_shift(""))
        self.assertIsNone(server._parse_pitch_shift(1.0))
        self.assertIsNone(server._parse_pitch_shift("1.000000"))
        self.assertAlmostEqual(server._parse_pitch_shift(1.10), 1.10)
        self.assertAlmostEqual(server._parse_pitch_shift("0.5"), 0.5)
        self.assertAlmostEqual(server._parse_pitch_shift(2.0), 2.0)

        for bad in (0.49, 2.01, 0, -1.0, float("nan"), float("inf"), True, False, "abc"):
            with self.assertRaises(ValueError, msg=f"Should reject {bad!r}"):
                server._parse_pitch_shift(bad)

        # Invalid pitch_shift fails BEFORE touching _make_client (zero API quota wasted)
        with patch.object(server, "_make_client", side_effect=AssertionError("Should not create client on invalid pitch_shift")):
            with self.assertRaises(ValueError):
                server._tool_generate_speech({"text": "hello", "pitch_shift": 2.5})
            with self.assertRaises(ValueError):
                server._tool_generate_dialogue({
                    "speakers": [{"name": "A", "voice": "Leda"}, {"name": "B", "voice": "Zephyr"}],
                    "turns": [{"speaker": "A", "text": "hi"}],
                    "pitch_shift": 0.2,
                })

    def test_08_pitch_shift_real_ffmpeg_rubberband_and_temp_cleanup(self) -> None:
        class FakeModels:
            def generate_content(self, **kwargs):
                return _fake_audio_response()

        fake_client = SimpleNamespace(models=FakeModels())
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            with patch.object(server, "_load_config", return_value={"output_dir": td}), \
                 patch.object(server, "_make_client", return_value=fake_client):
                # (A) Default pitch_shift (1.0 / omitted) skips ffmpeg completely
                with patch.object(server, "_apply_pitch_shift", side_effect=AssertionError("Must not invoke ffmpeg for 1.0")):
                    res_noop = server._tool_generate_speech({"text": "测试", "pitch_shift": 1.0, "output_path": "noop.wav"})
                    self.assertNotIn("pitch_shifted", res_noop)

                # (B) Speech pitch_shift=1.10 runs real ffmpeg rubberband, keeps valid 24kHz PCM WAV, cleans temp files
                res_speech = server._tool_generate_speech({"text": "やっほー！", "pitch_shift": 1.10, "output_path": "shifted_speech.wav"})
                self.assertEqual(res_speech["pitch_shifted"], True)
                self.assertEqual(res_speech["pitch_shift"], 1.1)
                self.assertEqual(res_speech["sample_rate_hz"], 24000)
                self.assertEqual(res_speech["channels"], 1)
                self.assertGreaterEqual(res_speech["duration_seconds"], 0.35)
                self.assertLessEqual(res_speech["duration_seconds"], 0.45)

                # (C) Dialogue pitch_shift=1.10 also runs real ffmpeg rubberband
                res_dlg = server._tool_generate_dialogue({
                    "speakers": [{"name": "A", "voice": "Leda"}, {"name": "B", "voice": "Zephyr"}],
                    "turns": [{"speaker": "A", "text": "やっほー！"}],
                    "pitch_shift": 1.10,
                    "output_path": "shifted_dialogue.wav",
                })
                self.assertEqual(res_dlg["pitch_shifted"], True)
                self.assertEqual(res_dlg["pitch_shift"], 1.1)
                self.assertEqual(res_dlg["sample_rate_hz"], 24000)

                # Verify zero leftover hidden temp files in output directory
                remaining = sorted(p.name for p in td_path.iterdir())
                self.assertEqual(remaining, ["noop.wav", "shifted_dialogue.wav", "shifted_speech.wav"])

                # (D) Simulated ffmpeg error cleans temp file and leaves original WAV intact
                orig_path = td_path / "noop.wav"
                orig_bytes = orig_path.read_bytes()
                failed_proc = subprocess.CompletedProcess(args=["ffmpeg"], returncode=1, stdout="", stderr="simulated filter error")
                with patch.object(server.subprocess, "run", return_value=failed_proc):
                    with self.assertRaisesRegex(RuntimeError, "simulated filter error"):
                        server._apply_pitch_shift(orig_path, 1.10)
                self.assertEqual(orig_path.read_bytes(), orig_bytes)
                self.assertEqual(sorted(p.name for p in td_path.iterdir()), ["noop.wav", "shifted_dialogue.wav", "shifted_speech.wav"])

    def test_09_multi_key_resolution_legacy_and_placeholder_skip(self) -> None:
        # (A) Legacy single api_key still works seamlessly
        legacy_cfg = {"api_key": "LEGACY_TEST_KEY_123456"}
        prof_leg = server._resolve_key_profile(legacy_cfg)
        self.assertEqual(prof_leg["name"], "default")
        self.assertTrue(prof_leg["configured"])
        self.assertEqual(server._get_api_key(legacy_cfg), "LEGACY_TEST_KEY_123456")

        # (B) Multi-key config skips empty / placeholder keys cleanly
        mk_cfg = {
            "active_key": "key2",
            "api_keys": {
                "key1": {"key": "PRIMARY_KEY_AAA111", "label": "主号", "budget_usd": 10.0, "initial_spent_usd": 0.5},
                "key2": {"key": "", "label": "空备用号", "budget_usd": 40.0},
                "key3": {"key": "YOUR_API_KEY_HERE", "label": "占位符", "budget_usd": 20.0},
            },
        }
        profs = {p["name"]: p for p in server._list_key_profiles(mk_cfg)}
        self.assertTrue(profs["key1"]["configured"])
        self.assertFalse(profs["key2"]["configured"])
        self.assertFalse(profs["key3"]["configured"])
        # Active key2 is empty -> falls back to configured key1 automatically
        resolved = server._resolve_key_profile(mk_cfg)
        self.assertEqual(resolved["name"], "key1")
        # Explicit request for unconfigured key2 raises clear ValueError
        with self.assertRaisesRegex(ValueError, "not configured"):
            server._resolve_key_profile(mk_cfg, key_name="key2")
        # Env var overrides default selection and attributes to matching profile if same key
        with patch.dict(os.environ, {"GEMINI_API_KEY": "PRIMARY_KEY_AAA111"}):
            self.assertEqual(server._resolve_key_profile(mk_cfg)["name"], "key1")
        with patch.dict(os.environ, {"GEMINI_API_KEY": "EXTERNAL_ENV_KEY_999"}):
            env_prof = server._resolve_key_profile(mk_cfg)
            self.assertEqual(env_prof["name"], "env")
            self.assertEqual(env_prof["key"], "EXTERNAL_ENV_KEY_999")

    def test_10_switch_key_atomic_and_reject_unconfigured(self) -> None:
        cfg_data = {
            "active_key": "key1",
            "api_keys": {
                "key1": {"key": "SECRET_KEY_ONE_111111", "label": "主号10", "budget_usd": 10.0, "initial_spent_usd": 0.5},
                "key2": {"key": "", "label": "备用40", "budget_usd": 40.0, "initial_spent_usd": 0.0},
                "key3": {"key": "SECRET_KEY_THREE_3333", "label": "可用号", "budget_usd": 25.0, "initial_spent_usd": 1.0},
            },
            "output_dir": str(self._tmp_dir / "out"),
        }
        server.CONFIG_PATH.write_text(json.dumps(cfg_data, indent=2), encoding="utf-8")

        # Refuses switching to empty/unconfigured key2
        with self.assertRaisesRegex(ValueError, "empty or unconfigured"):
            server._tool_switch_key({"key_name": "key2"})
        # Refuses unknown profile
        with self.assertRaisesRegex(ValueError, "Unknown API key profile"):
            server._tool_switch_key({"key_name": "nonexistent"})

        # Switches cleanly to configured key3 and persists atomically
        res = server._tool_switch_key({"key_name": "key3"})
        self.assertTrue(res["switched"])
        self.assertEqual(res["previous_key"], "key1")
        self.assertEqual(res["active_key"], "key3")
        self.assertEqual(res["profile"]["remaining_usd"], 24.0)
        reloaded = json.loads(server.CONFIG_PATH.read_text(encoding="utf-8"))
        self.assertEqual(reloaded["active_key"], "key3")
        self.assertEqual(reloaded["api_keys"]["key1"]["key"], "SECRET_KEY_ONE_111111")
        # Never leaks raw key in switch response
        res_blob = json.dumps(res, ensure_ascii=False)
        self.assertNotIn("SECRET_KEY_THREE_3333", res_blob)
        self.assertNotIn("SECRET_KEY_ONE_111111", res_blob)

    def test_11_usage_metadata_exact_and_pricing_2026_vs_2027(self) -> None:
        um = SimpleNamespace(
            prompt_token_count=2000,
            candidates_token_count=10000,
            thoughts_token_count=0,
            total_token_count=12000,
            candidates_tokens_details=[
                SimpleNamespace(modality="AUDIO", token_count=10000),
            ],
        )
        resp = SimpleNamespace(usage_metadata=um)
        dt_2026 = datetime(2026, 12, 7, 6, 0, tzinfo=timezone.utc)
        dt_2027 = datetime(2027, 1, 15, 6, 0, tzinfo=timezone.utc)

        # 2026 rate for 3.8-flash-tts: input $0.50/1M, audio $9.00/1M -> 0.001 + 0.090 = $0.091
        m26 = server._extract_usage_metrics(resp, model="gemini-3.8-flash-tts", input_chars=100, duration_seconds=400.0, now=dt_2026)
        self.assertFalse(m26["estimated"])
        self.assertEqual(m26["prompt_tokens"], 2000)
        self.assertEqual(m26["output_audio_tokens"], 10000)
        self.assertAlmostEqual(m26["cost_usd"], 0.091, places=6)
        self.assertEqual(m26["pricing"]["rate_tier"], "2026")

        # 2027 rate step-up for 3.8-flash-tts: input $1.00/1M, audio $18.00/1M -> 0.002 + 0.180 = $0.182
        m27 = server._extract_usage_metrics(resp, model="gemini-3.8-flash-tts", input_chars=100, duration_seconds=400.0, now=dt_2027)
        self.assertAlmostEqual(m27["cost_usd"], 0.182, places=6)
        self.assertEqual(m27["pricing"]["rate_tier"], "2027+")

        # 2.5-pro-preview-tts: input $1.00/1M, audio $20.00/1M -> 0.002 + 0.200 = $0.202
        mpro = server._extract_usage_metrics(resp, model="gemini-2.5-pro-preview-tts", input_chars=100, duration_seconds=400.0, now=dt_2026)
        self.assertAlmostEqual(mpro["cost_usd"], 0.202, places=6)

        # Fallback WAV duration estimate when usage_metadata is missing (40s * 25 = 1000 audio tokens)
        m_est = server._extract_usage_metrics(SimpleNamespace(usage_metadata=None), model="gemini-3.8-flash-tts", input_chars=50, duration_seconds=40.0, now=dt_2026)
        self.assertTrue(m_est["estimated"])
        self.assertEqual(m_est["output_audio_tokens"], 1000)
        self.assertEqual(m_est["prompt_tokens"], 30)
        self.assertAlmostEqual(m_est["cost_usd"], round((30 * 0.50 + 1000 * 9.00) / 1_000_000.0, 6), places=6)

    def test_12_initial_baseline_and_historical_wav_no_double_count(self) -> None:
        cfg_data = {
            "active_key": "key1",
            "api_keys": {
                "key1": {"key": "KEY1_BASELINE_TEST_001", "label": "主号10", "budget_usd": 10.0, "initial_spent_usd": 0.5},
                "key2": {"key": "", "label": "备用40", "budget_usd": 40.0, "initial_spent_usd": 0.0},
            },
            "output_dir": str(self._tmp_dir / "out"),
        }
        server.CONFIG_PATH.write_text(json.dumps(cfg_data, indent=2), encoding="utf-8")

        # Seed a historical_wav_archive entry (must NOT be double-counted on top of initial_spent_usd=0.5)
        server._append_usage_entry(server.USAGE_LOG_PATH, {
            "ts": "2026-12-06T15:00:00Z",
            "entry_type": "historical_wav_archive",
            "wav_kind": "tts",
            "file_name": "tts_old.wav",
            "key_name": "key1",
            "duration_seconds": 10.0,
            "output_audio_tokens": 250,
            "cost_usd": 0.00225,
            "included_in_initial_baseline": True,
        })

        # Before any live call: key1 spent == 0.50, remaining == 9.50; key2 unconfigured & remaining == 40.0
        st0 = server._tool_status()
        kmap0 = {k["name"]: k for k in st0["keys"]}
        self.assertEqual(kmap0["key1"]["total_spent_usd"], 0.5)
        self.assertEqual(kmap0["key1"]["remaining_usd"], 9.5)
        self.assertEqual(kmap0["key1"]["budget_status"], "ok")
        self.assertFalse(kmap0["key2"]["configured"])
        self.assertEqual(kmap0["key2"]["remaining_usd"], 40.0)
        self.assertEqual(kmap0["key2"]["budget_status"], "unconfigured")

        # Perform 1 live speech call with exact usage_metadata (1000 prompt + 10000 audio -> $0.0905 at 2026 rate)
        um = SimpleNamespace(
            prompt_token_count=1000,
            candidates_token_count=10000,
            total_token_count=11000,
            candidates_tokens_details=[SimpleNamespace(modality="AUDIO", token_count=10000)],
        )

        class FakeModels:
            def generate_content(self, **kwargs):
                return _fake_audio_response(usage_metadata=um)

        with patch.object(server, "_make_client", return_value=SimpleNamespace(models=FakeModels())):
            res = server._tool_generate_speech({"text": "テスト音声"})

        self.assertEqual(res["usage"]["key_name"], "key1")
        self.assertFalse(res["usage"]["estimated"])
        expected_call_cost = res["usage"]["cost_usd"]
        self.assertGreater(expected_call_cost, 0.0)
        self.assertAlmostEqual(res["usage"]["key_total_spent_usd"], round(0.5 + expected_call_cost, 6), places=6)
        self.assertAlmostEqual(res["usage"]["key_remaining_usd"], round(9.5 - expected_call_cost, 6), places=6)

        # tts_usage reports exact numbers + historical_wav_archive separately
        usage = server._tool_usage({"period": "today", "recent_limit": 5})
        self.assertEqual(usage["per_key"]["key1"]["period_calls"], 1)
        self.assertAlmostEqual(usage["per_key"]["key1"]["total_spent_usd"], round(0.5 + expected_call_cost, 6), places=6)
        self.assertEqual(usage["historical_wav_archive"]["count"], 1)
        self.assertTrue(usage["historical_wav_archive"]["included_in_initial_baseline"])
        self.assertEqual(len(usage["recent_calls"]), 1)

    def test_13_budget_warning_80pct_and_hard_block_100pct_with_override(self) -> None:
        # (A) 85% spent -> succeeds with budget_warning
        cfg_warn = {
            "active_key": "key1",
            "api_keys": {
                "key1": {"key": "KEY1_BUDGET_TEST_001", "label": "主号10", "budget_usd": 10.0, "initial_spent_usd": 8.5, "warn_ratio": 0.8},
            },
            "output_dir": str(self._tmp_dir / "out"),
        }
        server.CONFIG_PATH.write_text(json.dumps(cfg_warn, indent=2), encoding="utf-8")

        class FakeModels:
            def generate_content(self, **kwargs):
                return _fake_audio_response()

        with patch.object(server, "_make_client", return_value=SimpleNamespace(models=FakeModels())):
            res_warn = server._tool_generate_speech({"text": "预算预警测试"})
        self.assertIn("budget_warning", res_warn)
        self.assertEqual(res_warn["usage"]["budget_status"], "warning")

        # (B) 100% spent -> hard-blocks BEFORE calling _make_client (zero API call!)
        cfg_full = {
            "active_key": "key1",
            "api_keys": {
                "key1": {"key": "KEY1_BUDGET_TEST_001", "label": "主号10", "budget_usd": 10.0, "initial_spent_usd": 10.0, "warn_ratio": 0.8},
            },
            "output_dir": str(self._tmp_dir / "out"),
        }
        server.CONFIG_PATH.write_text(json.dumps(cfg_full, indent=2), encoding="utf-8")

        with patch.object(server, "_make_client", side_effect=AssertionError("Must block before touching API!")):
            with self.assertRaisesRegex(RuntimeError, "Budget limit reached"):
                server._tool_generate_speech({"text": "超预算应被拦截"})

        # (C) ignore_budget=True overrides the 100% hard block cleanly
        with patch.object(server, "_make_client", return_value=SimpleNamespace(models=FakeModels())):
            res_override = server._tool_generate_speech({"text": "强制放行", "ignore_budget": True})
        self.assertEqual(res_override["usage"]["budget_status"], "exhausted")
        self.assertIn("budget_warning", res_override)

    def test_14_auto_failover_on_429_skips_unconfigured_and_exhausted(self) -> None:
        cfg_data = {
            "active_key": "key1",
            "auto_failover_on_429": True,
            "api_keys": {
                "key1": {"key": "KEY1_RL_PRIMARY_001", "label": "主号", "budget_usd": 10.0, "initial_spent_usd": 0.5},
                "key2": {"key": "", "label": "未填备用", "budget_usd": 40.0, "initial_spent_usd": 0.0},
                "key3": {"key": "KEY3_EXHAUSTED_003", "label": "已用尽", "budget_usd": 5.0, "initial_spent_usd": 5.0},
                "key4": {"key": "KEY4_HEALTHY_004", "label": "健康备用", "budget_usd": 40.0, "initial_spent_usd": 0.0},
            },
            "output_dir": str(self._tmp_dir / "out"),
        }
        server.CONFIG_PATH.write_text(json.dumps(cfg_data, indent=2), encoding="utf-8")

        used_keys: list[str] = []

        def fake_make_client(cfg, *, api_key=None, key_name=None):
            k = api_key or server._get_api_key(cfg, key_name=key_name)
            used_keys.append(k)

            class FakeModels:
                def generate_content(self, **kwargs):
                    if k == "KEY1_RL_PRIMARY_001":
                        raise RuntimeError("429 RESOURCE_EXHAUSTED: quota exceeded")
                    return _fake_audio_response()

            return SimpleNamespace(models=FakeModels())

        with patch.object(server, "_make_client", side_effect=fake_make_client):
            res = server._tool_generate_speech({"text": "429自动切备用测试"})

        # Tried key1 -> skipped empty key2 and exhausted key3 -> succeeded on key4!
        self.assertEqual(used_keys, ["KEY1_RL_PRIMARY_001", "KEY4_HEALTHY_004"])
        self.assertEqual(res["usage"]["key_name"], "key4")
        self.assertEqual(res["usage"]["failover_from"], "key1")

        # Explicit key_name pins key1 -> does NOT auto-failover
        used_keys.clear()
        with patch.object(server, "_make_client", side_effect=fake_make_client):
            with self.assertRaisesRegex(RuntimeError, "429"):
                server._tool_generate_speech({"text": "锁定key1", "key_name": "key1"})
        self.assertEqual(used_keys, ["KEY1_RL_PRIMARY_001"])

        # Non-429 error (e.g. 400 geo block) does NOT failover
        def fake_make_client_400(cfg, *, api_key=None, key_name=None):
            k = api_key or server._get_api_key(cfg, key_name=key_name)
            used_keys.append(k)

            class FakeModels:
                def generate_content(self, **kwargs):
                    raise RuntimeError("400 FAILED_PRECONDITION: User location is not supported")

            return SimpleNamespace(models=FakeModels())

        used_keys.clear()
        with patch.object(server, "_make_client", side_effect=fake_make_client_400):
            with self.assertRaisesRegex(RuntimeError, "FAILED_PRECONDITION"):
                server._tool_generate_speech({"text": "非429不切换"})
        self.assertEqual(used_keys, ["KEY1_RL_PRIMARY_001"])

    def test_15_zero_secret_leak_in_logs_and_tool_outputs(self) -> None:
        secret1 = "TEST_FAKE_RAW_API_KEY_ONE_99999999"
        secret2 = "TEST_FAKE_RAW_API_KEY_TWO_88888888"
        cfg_data = {
            "active_key": "key1",
            "api_keys": {
                "key1": {"key": secret1, "label": "主号", "budget_usd": 10.0, "initial_spent_usd": 0.5},
                "key2": {"key": secret2, "label": "备用", "budget_usd": 40.0, "initial_spent_usd": 0.0},
            },
            "output_dir": str(self._tmp_dir / "out"),
        }
        server.CONFIG_PATH.write_text(json.dumps(cfg_data, indent=2), encoding="utf-8")

        class FakeModels:
            def generate_content(self, **kwargs):
                return _fake_audio_response()

        with patch.object(server, "_make_client", return_value=SimpleNamespace(models=FakeModels())):
            out_speech = server._tool_generate_speech({"text": "安全测试"})
            out_dlg = server._tool_generate_dialogue({
                "speakers": [{"name": "A", "voice": "Leda"}, {"name": "B", "voice": "Zephyr"}],
                "turns": [{"speaker": "A", "text": "安全测试对话"}],
            })
        out_status = server._tool_status()
        out_usage = server._tool_usage({"period": "all", "recent_limit": 10})
        out_switch = server._tool_switch_key({"key_name": "key2"})
        log_text = server.USAGE_LOG_PATH.read_text(encoding="utf-8")

        for blob in (
            json.dumps(out_speech, ensure_ascii=False),
            json.dumps(out_dlg, ensure_ascii=False),
            json.dumps(out_status, ensure_ascii=False),
            json.dumps(out_usage, ensure_ascii=False),
            json.dumps(out_switch, ensure_ascii=False),
            log_text,
        ):
            self.assertNotIn(secret1, blob)
            self.assertNotIn(secret2, blob)

    def _write_test_wav(self, path: Path, duration_sec: float = 0.2) -> Path:
        n = int(24000 * duration_sec)
        pcm = struct.pack(f"<{n}h", *([0] * n))
        with wave.open(str(path), "wb") as wf:
            wf.setnchannels(1)
            wf.setsampwidth(2)
            wf.setframerate(24000)
            wf.writeframes(pcm)
        return path

    def test_16_clone_voice_stateful_and_stateless_with_usage(self) -> None:
        cfg_data = {
            "active_key": "key1",
            "api_keys": {
                "key1": {"key": "SECRET_CLONE_KEY_1111", "label": "主号", "budget_usd": 10.0, "initial_spent_usd": 0.5},
                "key2": {"key": "SECRET_CLONE_KEY_2222", "label": "备用", "budget_usd": 40.0, "initial_spent_usd": 0.0},
            },
            "output_dir": str(self._tmp_dir / "out"),
        }
        server.CONFIG_PATH.write_text(json.dumps(cfg_data, indent=2), encoding="utf-8")

        src_wav = self._write_test_wav(self._tmp_dir / "source_ref.wav", 0.3)
        consent_mp3 = self._tmp_dir / "consent.mp3"
        consent_mp3.write_bytes(b"ID3FAKE_MP3_BYTES")

        captured: list[dict] = []
        sample_pcm_b64 = base64.b64encode(b"\x01\x00" * 1200).decode("ascii")

        class FakeVoices:
            def create(self, **kwargs):
                captured.append(kwargs)
                if kwargs.get("store", True):
                    return SimpleNamespace(
                        id="voice_cloned_abc123",
                        key=None,
                        display_name="My_Cloned_Voice",
                        type="replicated",
                        language_code="ja-JP",
                        model="models/gemini-3.8-flash-tts",
                        expire_time=datetime(2027, 12, 7, 0, 0, tzinfo=timezone.utc),
                        sample_audio=SimpleNamespace(data=sample_pcm_b64, mime_type="audio/L16;rate=24000"),
                        usage=SimpleNamespace(
                            total_input_tokens=500,
                            total_output_tokens=1000,
                            total_thought_tokens=0,
                            total_tokens=1500,
                            output_tokens_by_modality=[SimpleNamespace(modality="AUDIO", tokens=1000)],
                        ),
                    )
                return SimpleNamespace(
                    id=None,
                    key="voicekey_stateless_xyz",
                    type="replicated",
                    model="models/gemini-3.8-flash-tts",
                    expire_time=datetime(2026, 12, 14, 0, 0, tzinfo=timezone.utc),
                    sample_audio=None,
                    usage=None,
                )

        with patch.object(server, "_make_client", return_value=SimpleNamespace(voices=FakeVoices())):
            res_stored = server._tool_clone_voice({
                "source_audio_path": str(src_wav),
                "consent_audio_path": str(consent_mp3),
                "display_name": "My_Cloned_Voice",
                "language_code": "ja-JP",
                "key_name": "key2",
                "store": True,
            })
            res_stateless = server._tool_clone_voice({
                "source_audio_path": str(src_wav),
                "consent_audio_path": str(consent_mp3),
                "key_name": "key2",
                "store": False,
                "save_sample": False,
            })

        # Verify exact SDK payload for type='replicated'
        v0 = captured[0]["voice"]
        self.assertEqual(captured[0]["store"], True)
        self.assertEqual(v0["type"], "replicated")
        self.assertEqual(v0["replicated"]["source_audio"]["mime_type"], "audio/wav")
        self.assertEqual(v0["replicated"]["consent_audio"]["mime_type"], "audio/mpeg")
        self.assertEqual(base64.b64decode(v0["replicated"]["consent_audio"]["data"]), b"ID3FAKE_MP3_BYTES")

        # Verify stateful result + real VoiceOutput.usage accounting
        self.assertEqual(res_stored["id"], "voice_cloned_abc123")
        self.assertTrue(res_stored["has_sample_audio"])
        self.assertTrue(Path(res_stored["sample_audio_file"]["output_path"]).exists())
        self.assertEqual(res_stored["usage"]["key_name"], "key2")
        self.assertFalse(res_stored["usage"]["estimated"])
        self.assertEqual(res_stored["usage"]["prompt_tokens"], 500)
        self.assertEqual(res_stored["usage"]["output_audio_tokens"], 1000)
        self.assertGreater(res_stored["usage"]["cost_usd"], 0.0)

        # Verify stateless voicekey_ result
        self.assertEqual(captured[1]["store"], False)
        self.assertEqual(res_stateless["key"], "voicekey_stateless_xyz")
        self.assertFalse(res_stateless["store"])

        # Zero secret leak in outputs and usage_log.jsonl
        log_text = server.USAGE_LOG_PATH.read_text(encoding="utf-8")
        for blob in (json.dumps(res_stored), json.dumps(res_stateless), log_text):
            self.assertNotIn("SECRET_CLONE_KEY_1111", blob)
            self.assertNotIn("SECRET_CLONE_KEY_2222", blob)

    def test_17_clone_voice_validation_and_fail_fast(self) -> None:
        valid_wav = self._write_test_wav(self._tmp_dir / "valid.wav")
        empty_wav = self._tmp_dir / "empty.wav"
        empty_wav.write_bytes(b"")
        unknown_ext = self._tmp_dir / "audio.xyz"
        unknown_ext.write_bytes(b"1234")

        with patch.object(server, "_make_client", side_effect=AssertionError("Must validate files before calling API")):
            with self.assertRaises(FileNotFoundError):
                server._tool_clone_voice({
                    "source_audio_path": str(self._tmp_dir / "missing.wav"),
                    "consent_audio_path": str(valid_wav),
                })
            with self.assertRaisesRegex(ValueError, "empty"):
                server._tool_clone_voice({
                    "source_audio_path": str(valid_wav),
                    "consent_audio_path": str(empty_wav),
                })
            with self.assertRaisesRegex(ValueError, "Cannot infer MIME type"):
                server._tool_clone_voice({
                    "source_audio_path": str(unknown_ext),
                    "consent_audio_path": str(valid_wav),
                })

    def test_18_clone_voice_budget_guard_and_override(self) -> None:
        cfg_full = {
            "active_key": "key1",
            "api_keys": {
                "key1": {"key": "KEY1_CLONE_EXHAUSTED", "label": "主号", "budget_usd": 10.0, "initial_spent_usd": 10.0},
            },
            "output_dir": str(self._tmp_dir / "out"),
        }
        server.CONFIG_PATH.write_text(json.dumps(cfg_full, indent=2), encoding="utf-8")
        wav = self._write_test_wav(self._tmp_dir / "ref.wav")

        with patch.object(server, "_make_client", side_effect=AssertionError("Must hard-block at 100% budget")):
            with self.assertRaisesRegex(RuntimeError, "Budget limit reached"):
                server._tool_clone_voice({
                    "source_audio_path": str(wav),
                    "consent_audio_path": str(wav),
                })

        class FakeVoices:
            def create(self, **kwargs):
                return SimpleNamespace(id="voice_override_ok", type="replicated", model="models/gemini-3.8-flash-tts")

        with patch.object(server, "_make_client", return_value=SimpleNamespace(voices=FakeVoices())):
            res = server._tool_clone_voice({
                "source_audio_path": str(wav),
                "consent_audio_path": str(wav),
                "ignore_budget": True,
                "save_sample": False,
            })
        self.assertEqual(res["id"], "voice_override_ok")
        self.assertEqual(res["usage"]["budget_status"], "exhausted")


if __name__ == "__main__":
    unittest.main()
