#!/usr/bin/env python3
"""Stdio MCP server for Google AI Studio Gemini TTS (Speech Generation) API."""

from __future__ import annotations

import base64
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile
import wave
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from google import genai
from google.genai import types

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = Path(os.environ.get("AISTUDIO_TTS_CONFIG", str(BASE_DIR / "config.json")))
USAGE_LOG_PATH = Path(os.environ.get("AISTUDIO_TTS_USAGE_LOG", str(BASE_DIR / "usage_log.jsonl")))
DEFAULT_MODEL = "gemini-3.8-flash-tts"
DEFAULT_VOICE = "Leda"
DEFAULT_PROXY = ""
DEFAULT_WARN_RATIO = 0.80
AUDIO_TOKENS_PER_SECOND = 25.0

# Official Gemini TTS API pricing (USD per 1M tokens).
# 3.8 Flash / Flash-Lite promotional rates apply through 2026-12-31, stepping up on 2027-01-01.
MODEL_PRICING_2026: dict[str, dict[str, float]] = {
    "gemini-3.8-flash-tts": {"input_text": 0.50, "output_audio": 9.00},
    "gemini-3.8-flash-lite-tts": {"input_text": 0.50, "output_audio": 6.00},
    "gemini-3.1-flash-tts-preview": {"input_text": 0.50, "output_audio": 10.00},
    "gemini-2.5-flash-preview-tts": {"input_text": 0.50, "output_audio": 10.00},
    "gemini-2.5-flash-tts": {"input_text": 0.50, "output_audio": 10.00},
    "gemini-2.5-pro-preview-tts": {"input_text": 1.00, "output_audio": 20.00},
    "gemini-2.5-pro-tts": {"input_text": 1.00, "output_audio": 20.00},
}
MODEL_PRICING_2027: dict[str, dict[str, float]] = {
    **MODEL_PRICING_2026,
    "gemini-3.8-flash-tts": {"input_text": 1.00, "output_audio": 18.00},
    "gemini-3.8-flash-lite-tts": {"input_text": 1.00, "output_audio": 12.00},
}
_PLACEHOLDER_KEY_PATTERNS = (
    "your_api_key",
    "your-api-key",
    "replace_me",
    "replace-me",
    "todo",
    "changeme",
    "put_key_here",
)

DEFAULT_SAFETY_SETTINGS = [
    types.SafetySetting(category=types.HarmCategory.HARM_CATEGORY_HARASSMENT, threshold=types.HarmBlockThreshold.OFF),
    types.SafetySetting(category=types.HarmCategory.HARM_CATEGORY_HATE_SPEECH, threshold=types.HarmBlockThreshold.OFF),
    types.SafetySetting(category=types.HarmCategory.HARM_CATEGORY_SEXUALLY_EXPLICIT, threshold=types.HarmBlockThreshold.OFF),
    types.SafetySetting(category=types.HarmCategory.HARM_CATEGORY_DANGEROUS_CONTENT, threshold=types.HarmBlockThreshold.OFF),
    types.SafetySetting(category=types.HarmCategory.HARM_CATEGORY_CIVIC_INTEGRITY, threshold=types.HarmBlockThreshold.OFF),
]

PREBUILT_VOICES = [
    {"name": "Zephyr", "tone": "Bright"}, {"name": "Puck", "tone": "Upbeat"},
    {"name": "Charon", "tone": "Informative"}, {"name": "Kore", "tone": "Firm"},
    {"name": "Fenrir", "tone": "Excitable"}, {"name": "Leda", "tone": "Youthful"},
    {"name": "Orus", "tone": "Firm"}, {"name": "Aoede", "tone": "Breezy"},
    {"name": "Callirrhoe", "tone": "Easy-going"}, {"name": "Autonoe", "tone": "Bright"},
    {"name": "Enceladus", "tone": "Breathy"}, {"name": "Iapetus", "tone": "Clear"},
    {"name": "Umbriel", "tone": "Easy-going"}, {"name": "Algieba", "tone": "Smooth"},
    {"name": "Despina", "tone": "Smooth"}, {"name": "Erinome", "tone": "Clear"},
    {"name": "Algenib", "tone": "Gravelly"}, {"name": "Rasalgethi", "tone": "Informative"},
    {"name": "Laomedeia", "tone": "Upbeat"}, {"name": "Achernar", "tone": "Soft"},
    {"name": "Alnilam", "tone": "Firm"}, {"name": "Schedar", "tone": "Even"},
    {"name": "Gacrux", "tone": "Mature"}, {"name": "Pulcherrima", "tone": "Forward"},
    {"name": "Achird", "tone": "Friendly"}, {"name": "Zubenelgenubi", "tone": "Casual"},
    {"name": "Vindemiatrix", "tone": "Gentle"}, {"name": "Sadachbia", "tone": "Lively"},
    {"name": "Sadaltager", "tone": "Knowledgeable"}, {"name": "Sulafat", "tone": "Warm"},
]
PREBUILT_VOICE_NAMES = {v["name"].lower() for v in PREBUILT_VOICES}
OMIT_VOICE_VALUES = {"none", "omit"}

_STRING_OR_ARRAY_SCHEMA = {
    "oneOf": [
        {"type": "string"},
        {"type": "array", "items": {"type": "string"}},
    ]
}

TOOLS = [
    {
        "name": "tts_status",
        "description": "Check Google AI Studio TTS MCP configuration status (active API key, all configured/unconfigured key profiles with budget & remaining USD summary, default model/voice, output directory, proxy, SDK version). Read-only, zero quota cost.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "tts_usage",
        "description": "Query local Gemini TTS usage ledger (calls, characters, audio duration, exact input/output tokens, estimated USD cost, per-key budget & remaining balance, plus historical WAV archive baseline). Read-only, zero quota cost.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key_name": {"type": "string", "description": "Optional API key profile name to filter (e.g. 'key1', 'key2'). Omit to summarize all keys."},
                "period": {"type": "string", "enum": ["all", "month", "today"], "default": "all", "description": "Aggregation window for call/token/cost totals ('all', 'month', or 'today'). Budget spent/remaining always reflects lifetime key usage."},
                "recent_limit": {"type": "integer", "minimum": 0, "maximum": 100, "default": 10, "description": "Number of recent real API call records to include (default: 10)."},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "tts_switch_key",
        "description": "Switch the active API key profile stored in config.json (takes effect immediately, zero restart). Refuses switching to an empty/unconfigured profile.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key_name": {"type": "string", "description": "Target API key profile name defined in config.json api_keys (e.g. 'key1', 'key2')."},
            },
            "required": ["key_name"],
            "additionalProperties": False,
        },
    },
    {
        "name": "tts_list_models",
        "description": "List TTS / audio-capable models available on the configured Google AI Studio API key.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "all_models": {"type": "boolean", "default": False},
                "key_name": {"type": "string", "description": "Optional API key profile name override for this request."},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "tts_list_voices",
        "description": "List available Gemini TTS voices (30 curated prebuilt studio voices, plus optional include_library=true to query Extended Voice Library & stored custom voices with filters such as language_code, gender, pitch, persona, accent, contexts, region_code, voice_type, search).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "include_library": {"type": "boolean", "default": False},
                "search": {"type": "string", "description": "Case-insensitive substring search against display_name and description."},
                "language_code": {**_STRING_OR_ARRAY_SCHEMA, "description": "Filter library voices by BCP-47 language code(s), e.g. 'ja-JP' or ['ja-JP', 'zh-CN']."},
                "gender": {**_STRING_OR_ARRAY_SCHEMA, "description": "Filter library voices by gender presentation ('female', 'male', 'neutral')."},
                "pitch": {**_STRING_OR_ARRAY_SCHEMA, "description": "Filter library voices by pitch ('low', 'medium', 'high')."},
                "persona": {**_STRING_OR_ARRAY_SCHEMA, "description": "Filter library voices by persona descriptor."},
                "accent": {**_STRING_OR_ARRAY_SCHEMA, "description": "Filter library voices by accent descriptor."},
                "contexts": {**_STRING_OR_ARRAY_SCHEMA, "description": "Filter library voices by usage context."},
                "region_code": {**_STRING_OR_ARRAY_SCHEMA, "description": "Filter library voices by region code (e.g. 'JP', 'US')."},
                "voice_type": {**_STRING_OR_ARRAY_SCHEMA, "description": "Filter library voices by type ('prebuilt', 'prompted', 'replicated')."},
                "page_token": {"type": "string", "description": "Optional pagination token returned by a previous include_library=true call."},
                "limit": {"type": "integer", "default": 50, "description": "Max voices per page (1-1000, default: 50)."},
                "key_name": {"type": "string", "description": "Optional API key profile name override when include_library=true."},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "tts_create_voice",
        "description": "Design or remix a persistent custom Gemini TTS voice (voice_... ID) via Voice Design / Voice Remixing (POST /v1beta/voices, store=true). Supports creating from a natural-language prompt or remixing an existing prebuilt/custom base_voice, optionally saving returned preview sample_audio to WAV. Tip: use pure acoustic timbre descriptors (high-pitched, bright, light, sweet, delicate, airy anime voice actress) and avoid literal underage/child age terms, which Google Voice Design safety filters block.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {"type": "string", "description": "Required natural-language voice description (English acoustic keywords recommended, e.g. age, pitch, timbre, accent, speaking manner)."},
                "base_voice": {"type": "string", "description": "Optional prebuilt voice name (e.g. 'Leda', 'Achernar') or existing custom voice ID ('voice_...') to remix/alter."},
                "display_name": {"type": "string", "description": "Optional user-provided display name for the stored custom voice."},
                "description": {"type": "string", "description": "Optional descriptive summary of vocal timbre/personality."},
                "language_code": {"type": "string", "description": "Optional primary BCP-47 language tag (e.g. 'ja-JP', 'zh-CN')."},
                "region_code": {"type": "string", "description": "Optional ISO 3166-1 alpha-2 region code (e.g. 'JP')."},
                "gender": {"type": "string", "description": "Optional gender presentation ('female', 'male', 'neutral')."},
                "pitch": {"type": "string", "enum": ["low", "medium", "high"], "description": "Optional pitch metadata ('low', 'medium', 'high')."},
                "accent": {"type": "string", "description": "Optional regional accent descriptor (e.g. 'Tokyo')."},
                "persona": {"type": "string", "description": "Optional persona descriptor."},
                "context": {"type": "string", "description": "Optional usage context (e.g. 'Character', 'Conversational')."},
                "model": {"type": "string", "description": "Optional voice design model override (omit to use Google's default)."},
                "store": {"type": "boolean", "default": True, "description": "Persist voice on Google servers and return voice_... ID (must be true for prompted voices)."},
                "save_sample": {"type": "boolean", "default": True, "description": "Save returned sample_audio preview locally if present."},
                "sample_output_path": {"type": "string", "description": "Optional local output path for preview sample_audio."},
                "key_name": {"type": "string", "description": "Optional API key profile name override for this request."},
            },
            "required": ["prompt"],
            "additionalProperties": False,
        },
    },
    {
        "name": "tts_clone_voice",
        "description": "Clone/replicate a custom Gemini TTS voice via Google Voice Replication (POST /v1beta/voices, type='replicated'). Requires BOTH a clean reference speech audio file (source_audio_path, 10-30s recommended) AND a genuine speaker-recorded consent audio file (consent_audio_path) reading Google's mandatory verbatim consent phrase in the matching language (EN: 'I am the owner of this voice and I consent to Google using this voice to create a synthetic voice model.' / JA: '私はこの音声の所有者であり、Googleがこの音声を使用して音声合成モデルを作成することを承認します。' / ZH: '我是此声音的拥有者并授权谷歌使用此声音创建语音合成模型。'). Supports store=true (persistent voice_... ID, 1-year sliding TTL) or store=false (stateless voicekey_..., 7-day TTL), multi-key key_name, USD ledger logging, and budget guard.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source_audio_path": {"type": "string", "description": "Required path to local reference speech audio file (.wav, .mp3, .ogg, .flac, .m4a; 10-30s clean natural speech recommended)."},
                "consent_audio_path": {"type": "string", "description": "Required path to local audio file of the SAME speaker reading Google's mandatory verbatim consent statement."},
                "source_mime_type": {"type": "string", "description": "Optional IANA MIME type override for source audio (auto-inferred from extension if omitted, e.g. 'audio/wav', 'audio/mpeg')."},
                "consent_mime_type": {"type": "string", "description": "Optional IANA MIME type override for consent audio (auto-inferred from extension if omitted)."},
                "display_name": {"type": "string", "description": "Optional display name for the stored voice (when store=true)."},
                "description": {"type": "string", "description": "Optional descriptive summary of vocal timbre/personality."},
                "language_code": {"type": "string", "description": "Optional primary BCP-47 language tag (e.g. 'ja-JP', 'zh-CN', 'en-US')."},
                "region_code": {"type": "string", "description": "Optional ISO 3166-1 alpha-2 region code (e.g. 'JP', 'CN', 'US')."},
                "gender": {"type": "string", "description": "Optional gender presentation ('female', 'male', 'neutral')."},
                "pitch": {"type": "string", "enum": ["low", "medium", "high"], "description": "Optional pitch metadata ('low', 'medium', 'high')."},
                "accent": {"type": "string", "description": "Optional regional accent descriptor."},
                "persona": {"type": "string", "description": "Optional persona descriptor."},
                "context": {"type": "string", "description": "Optional usage context (e.g. 'Character', 'Conversational')."},
                "model": {"type": "string", "description": "Optional voice replication model override (omit to use Google's default)."},
                "store": {"type": "boolean", "default": True, "description": "If true (default), persists on Google servers and returns voice_... ID; if false, returns stateless client-managed voicekey_... (7-day TTL)."},
                "save_sample": {"type": "boolean", "default": True, "description": "Save returned sample_audio preview locally if present."},
                "sample_output_path": {"type": "string", "description": "Optional local output path for preview sample_audio."},
                "key_name": {"type": "string", "description": "Optional API key profile name override for this request (e.g. 'key1', 'key2')."},
                "ignore_budget": {"type": "boolean", "default": False, "description": "If true, bypass the 100% hard budget block for this call."},
            },
            "required": ["source_audio_path", "consent_audio_path"],
            "additionalProperties": False,
        },
    },
    {
        "name": "tts_delete_voice",
        "description": "Delete a custom stored Gemini TTS voice (store=true) by voice_... ID or voices/voice_... resource name.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "voice_id": {"type": "string", "description": "Custom stored voice ID (e.g. 'voice_abc123' or 'voices/voice_abc123')."},
                "key_name": {"type": "string", "description": "Optional API key profile name override for this request."},
            },
            "required": ["voice_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "tts_generate_speech",
        "description": "Generate single-speaker speech audio (WAV) using Google AI Studio Gemini TTS (default: gemini-3.8-flash-tts with default voice Leda; also supports gemini-3.8-flash-lite-tts, gemini-3.1-flash-tts-preview, gemini-2.5-flash-preview-tts, gemini-2.5-pro-preview-tts). On 3.8+, style is passed via speech_metadata.style and text supports <...> tags; on <3.8, full #### TRANSCRIPT scripts pass through verbatim. Supports optional pitch_shift (0.5-2.0, default 1.0; recommended youthful/cute shift: 1.10 = +10%) via ffmpeg rubberband, multi-key selection, exact USD usage ledger, and budget guard.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "text": {"type": "string", "description": "Transcript text to speak (on 3.8+, spoken verbatim with optional <breath>/<giggle>/<whispering> tags; on <3.8, may contain #### TRANSCRIPT script)."},
                "voice": {"type": "string", "description": "Prebuilt voice name (default: Leda; e.g. Leda, Achernar, Zephyr), Extended Voice Library ID, custom voice ID (voice_... / voicekey_... / voices/...), or 'none'/'omit' to omit voice_config."},
                "omit_voice": {"type": "boolean", "default": False, "description": "If true, omit voice_config from SpeechConfig completely (lets the API pick its platform default)."},
                "style": {"type": "string", "description": "Optional speaking style, tone, emotion, or pacing direction (English acoustic descriptors recommended; avoid age/gender/meta-rules on 3.8)."},
                "model": {"type": "string", "description": "Gemini TTS model name (default: gemini-3.8-flash-tts)."},
                "language_code": {"type": "string", "description": "Optional BCP-47 language code (usually auto-detected)."},
                "text_normalization": {"type": "string", "enum": ["AUTO", "ENABLED", "DISABLED"], "description": "Optional SpeechConfig.text_normalization mode ('AUTO', 'ENABLED', or 'DISABLED'). Omit by default: gemini-3.8-flash-tts currently returns 400 if this field is set."},
                "pitch_shift": {"type": "number", "minimum": 0.5, "maximum": 2.0, "default": 1.0, "description": "Optional lossless post-synthesis pitch multiplier via ffmpeg rubberband=pitch=<val> (0.5-2.0, default: 1.0 = no processing; recommended youthful/cute shift: 1.10 for +10%)."},
                "output_path": {"type": "string", "description": "Optional output .wav path."},
                "key_name": {"type": "string", "description": "Optional API key profile name override for this call (e.g. 'key1', 'key2')."},
                "ignore_budget": {"type": "boolean", "default": False, "description": "If true, bypass the 100% hard budget block for this call."},
            },
            "required": ["text"],
            "additionalProperties": False,
        },
    },
    {
        "name": "tts_generate_dialogue",
        "description": "Generate multi-speaker dialogue or podcast audio (WAV) using Google AI Studio Gemini TTS. Note: on gemini-3.8-flash-tts, multiSpeakerVoiceConfig supports at most 2 speakers per request and only accepts prebuilt voices (custom voice_... IDs are not supported in multi-speaker mode). Supports optional pitch_shift (0.5-2.0, default 1.0; recommended youthful/cute shift: 1.10) via ffmpeg rubberband, multi-key selection, exact USD usage ledger, and budget guard.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "speakers": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {"name": {"type": "string"}, "voice": {"type": "string"}},
                        "required": ["name", "voice"],
                    },
                    "minItems": 2,
                    "description": "Speaker-to-voice mappings (gemini-3.8 supports up to 2 prebuilt speakers per call).",
                },
                "turns": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {"speaker": {"type": "string"}, "text": {"type": "string"}, "style": {"type": "string"}},
                        "required": ["speaker", "text"],
                    },
                    "minItems": 1,
                },
                "model": {"type": "string"},
                "language_code": {"type": "string"},
                "text_normalization": {"type": "string", "enum": ["AUTO", "ENABLED", "DISABLED"], "description": "Optional SpeechConfig.text_normalization mode (omit on gemini-3.8-flash-tts, which currently rejects it)."},
                "pitch_shift": {"type": "number", "minimum": 0.5, "maximum": 2.0, "default": 1.0, "description": "Optional lossless post-synthesis pitch multiplier via ffmpeg rubberband=pitch=<val> (0.5-2.0, default: 1.0 = no processing; recommended youthful/cute shift: 1.10 for +10%)."},
                "output_path": {"type": "string"},
                "key_name": {"type": "string", "description": "Optional API key profile name override for this call (e.g. 'key1', 'key2')."},
                "ignore_budget": {"type": "boolean", "default": False, "description": "If true, bypass the 100% hard budget block for this call."},
            },
            "required": ["speakers", "turns"],
            "additionalProperties": False,
        },
    },
]


def _load_config() -> dict[str, Any]:
    if CONFIG_PATH.exists():
        try:
            return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
        except Exception as exc:
            sys.stderr.write(f"[google-aistudio-tts-mcp] Warning reading {CONFIG_PATH}: {exc}\n")
    return {}


def _save_config(cfg: dict[str, Any]) -> None:
    CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".config_", suffix=".json", dir=str(CONFIG_PATH.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        tmp_path.write_text(json.dumps(cfg, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        os.replace(tmp_path, CONFIG_PATH)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def _is_configured_key(raw: Any) -> bool:
    if not isinstance(raw, str):
        return False
    s = raw.strip()
    if len(s) < 4:
        return False
    if (s.startswith("<") and s.endswith(">")) or (s.startswith("[") and s.endswith("]")):
        return False
    low = s.lower()
    if any(pat in low for pat in _PLACEHOLDER_KEY_PATTERNS):
        return False
    return True


def _mask_api_key(key: str) -> str:
    if not _is_configured_key(key):
        return ""
    s = key.strip()
    return f"{s[:6]}...{s[-4:]}" if len(s) >= 12 else "(set)"


def _key_fingerprint(key: str) -> str:
    if not _is_configured_key(key):
        return ""
    return hashlib.sha256(key.strip().encode("utf-8")).hexdigest()[:8]


def _to_optional_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, str) and not val.strip():
        return None
    try:
        num = float(val)
    except (TypeError, ValueError):
        return None
    return num if math.isfinite(num) else None


def _get_usage_log_path(cfg: dict[str, Any]) -> Path:
    raw = str(cfg.get("usage_log_path") or "").strip()
    if raw:
        p = Path(raw)
        return p if p.is_absolute() else (BASE_DIR / p)
    env_override = os.environ.get("AISTUDIO_TTS_USAGE_LOG", "").strip()
    if env_override:
        return Path(env_override)
    return USAGE_LOG_PATH


def _list_key_profiles(cfg: dict[str, Any]) -> list[dict[str, Any]]:
    profiles: list[dict[str, Any]] = []
    raw_map = cfg.get("api_keys")
    if isinstance(raw_map, dict) and raw_map:
        for name, entry in raw_map.items():
            pname = str(name).strip()
            if not pname:
                continue
            if isinstance(entry, str):
                key_val = entry.strip()
                label = pname
                budget_usd = None
                initial_spent = 0.0
                warn_ratio = DEFAULT_WARN_RATIO
            elif isinstance(entry, dict):
                key_val = str(entry.get("key") or entry.get("api_key") or "").strip()
                label = str(entry.get("label") or pname).strip()
                budget_usd = _to_optional_float(entry.get("budget_usd"))
                if budget_usd is None:
                    budget_usd = _to_optional_float(entry.get("monthly_budget_usd"))
                initial_spent = max(0.0, _to_optional_float(entry.get("initial_spent_usd")) or 0.0)
                wr = _to_optional_float(entry.get("warn_ratio"))
                warn_ratio = wr if (wr is not None and 0.0 < wr <= 1.0) else DEFAULT_WARN_RATIO
            else:
                continue
            configured = _is_configured_key(key_val)
            profiles.append({
                "name": pname,
                "label": label,
                "key": key_val if configured else "",
                "configured": configured,
                "preview": _mask_api_key(key_val),
                "fingerprint": _key_fingerprint(key_val),
                "budget_usd": budget_usd,
                "initial_spent_usd": round(initial_spent, 6),
                "warn_ratio": warn_ratio,
                "source": "config.api_keys",
            })
        # Backward compat: if top-level api_key is set and no profile is configured, expose legacy fallback
        legacy_key = str(cfg.get("api_key") or "").strip()
        if _is_configured_key(legacy_key) and not any(p["configured"] for p in profiles):
            profiles.insert(0, {
                "name": "default",
                "label": "default (legacy api_key)",
                "key": legacy_key,
                "configured": True,
                "preview": _mask_api_key(legacy_key),
                "fingerprint": _key_fingerprint(legacy_key),
                "budget_usd": _to_optional_float(cfg.get("budget_usd")),
                "initial_spent_usd": round(max(0.0, _to_optional_float(cfg.get("initial_spent_usd")) or 0.0), 6),
                "warn_ratio": DEFAULT_WARN_RATIO,
                "source": "config.api_key",
            })
        return profiles

    legacy_key = str(cfg.get("api_key") or "").strip()
    if _is_configured_key(legacy_key):
        profiles.append({
            "name": "default",
            "label": str(cfg.get("api_key_label") or "default").strip(),
            "key": legacy_key,
            "configured": True,
            "preview": _mask_api_key(legacy_key),
            "fingerprint": _key_fingerprint(legacy_key),
            "budget_usd": _to_optional_float(cfg.get("budget_usd")),
            "initial_spent_usd": round(max(0.0, _to_optional_float(cfg.get("initial_spent_usd")) or 0.0), 6),
            "warn_ratio": DEFAULT_WARN_RATIO,
            "source": "config.api_key",
        })
    return profiles


def _get_env_api_key() -> tuple[str, str]:
    for env_name in ("GEMINI_API_KEY", "GOOGLE_API_KEY"):
        val = os.environ.get(env_name, "").strip()
        if _is_configured_key(val):
            return env_name, val
    return "", ""


def _resolve_key_profile(
    cfg: dict[str, Any],
    key_name: str | None = None,
    *,
    allow_missing: bool = False,
) -> dict[str, Any] | None:
    profiles = _list_key_profiles(cfg)
    by_name = {p["name"]: p for p in profiles}
    req_name = str(key_name or "").strip()

    if req_name:
        if req_name not in by_name:
            known = ", ".join(by_name.keys()) or "(none)"
            raise ValueError(f"Unknown API key profile '{req_name}'. Available profiles: {known}.")
        prof = by_name[req_name]
        if not prof["configured"]:
            raise ValueError(
                f"API key profile '{req_name}' is not configured yet. Fill 'api_keys.{req_name}.key' in {CONFIG_PATH}."
            )
        return prof

    env_name, env_val = _get_env_api_key()
    if env_val:
        for prof in profiles:
            if prof["configured"] and prof["key"] == env_val:
                return prof
        return {
            "name": "env",
            "label": f"env:{env_name}",
            "key": env_val,
            "configured": True,
            "preview": _mask_api_key(env_val),
            "fingerprint": _key_fingerprint(env_val),
            "budget_usd": None,
            "initial_spent_usd": 0.0,
            "warn_ratio": DEFAULT_WARN_RATIO,
            "source": f"env:{env_name}",
        }

    active_name = str(cfg.get("active_key") or "").strip()
    if active_name and active_name in by_name and by_name[active_name]["configured"]:
        return by_name[active_name]

    for prof in profiles:
        if prof["configured"]:
            return prof

    if allow_missing:
        return None
    raise RuntimeError(
        f"Missing AI Studio API key. Fill 'api_keys.<name>.key' or 'api_key' in {CONFIG_PATH}, or set GEMINI_API_KEY env."
    )


def _get_api_key(cfg: dict[str, Any], key_name: str | None = None) -> str:
    prof = _resolve_key_profile(cfg, key_name=key_name, allow_missing=True)
    return str(prof["key"]) if prof and prof.get("configured") else ""


def _get_proxy_url(cfg: dict[str, Any]) -> str:
    for k in ("AISTUDIO_TTS_PROXY", "HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"):
        v = os.environ.get(k, "").strip()
        if v:
            return v
    return str(cfg.get("proxy_url") or DEFAULT_PROXY).strip()


def _get_output_dir(cfg: dict[str, Any]) -> Path:
    p = Path(str(cfg.get("output_dir") or (BASE_DIR / "outputs")).strip())
    p.mkdir(parents=True, exist_ok=True)
    return p


def _make_client(cfg: dict[str, Any], *, api_key: str | None = None, key_name: str | None = None) -> genai.Client:
    resolved_key = str(api_key or "").strip() if api_key is not None else ""
    if not _is_configured_key(resolved_key):
        prof = _resolve_key_profile(cfg, key_name=key_name, allow_missing=False)
        resolved_key = str(prof["key"]) if prof else ""
    if not _is_configured_key(resolved_key):
        raise RuntimeError(
            f"Missing AI Studio API key. Fill 'api_keys.<name>.key' or 'api_key' in {CONFIG_PATH}, or set GEMINI_API_KEY env."
        )
    proxy = _get_proxy_url(cfg)
    if proxy:
        os.environ["HTTPS_PROXY"] = proxy
        os.environ["HTTP_PROXY"] = proxy
    return genai.Client(api_key=resolved_key, http_options=types.HttpOptions(api_version="v1beta"))


def _make_client_for_profile(
    cfg: dict[str, Any],
    profile: dict[str, Any] | None,
    *,
    is_override_or_failover: bool = False,
) -> genai.Client:
    if is_override_or_failover and profile and profile.get("configured"):
        return _make_client(cfg, api_key=profile["key"])
    return _make_client(cfg)


def _field(obj: Any, name: str, default: Any = None) -> Any:
    if obj is None:
        return default
    if isinstance(obj, dict):
        return obj.get(name, default)
    return getattr(obj, name, default)


def _to_int(val: Any) -> int:
    if val is None or isinstance(val, bool):
        return 0
    try:
        return max(0, int(val))
    except (TypeError, ValueError):
        return 0


def _resolve_model_pricing(
    model: str,
    cfg: dict[str, Any] | None = None,
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    dt = now or datetime.now(timezone.utc)
    norm_model = str(model or DEFAULT_MODEL).strip().removeprefix("models/").lower()
    table = MODEL_PRICING_2027 if dt.year >= 2027 else MODEL_PRICING_2026

    custom_pricing = cfg.get("pricing") if isinstance(cfg, dict) else None
    if isinstance(custom_pricing, dict):
        for k, v in custom_pricing.items():
            if str(k).strip().removeprefix("models/").lower() == norm_model and isinstance(v, dict):
                inp = _to_optional_float(v.get("input_text"))
                out_a = _to_optional_float(v.get("output_audio"))
                if inp is not None and out_a is not None:
                    return {
                        "model": norm_model,
                        "input_text_per_1m": inp,
                        "output_audio_per_1m": out_a,
                        "rate_tier": "custom",
                        "fallback": False,
                    }

    if norm_model in table:
        r = table[norm_model]
        return {
            "model": norm_model,
            "input_text_per_1m": r["input_text"],
            "output_audio_per_1m": r["output_audio"],
            "rate_tier": "2027+" if dt.year >= 2027 else "2026",
            "fallback": False,
        }

    # Prefix/substring fallback for preview or dated snapshots
    for key, r in table.items():
        if norm_model.startswith(key) or key in norm_model:
            return {
                "model": norm_model,
                "input_text_per_1m": r["input_text"],
                "output_audio_per_1m": r["output_audio"],
                "rate_tier": "2027+" if dt.year >= 2027 else "2026",
                "fallback": False,
            }

    default_r = table[DEFAULT_MODEL]
    return {
        "model": norm_model,
        "input_text_per_1m": default_r["input_text"],
        "output_audio_per_1m": default_r["output_audio"],
        "rate_tier": "2027+" if dt.year >= 2027 else "2026",
        "fallback": True,
    }


def _extract_usage_metrics(
    response: Any,
    *,
    model: str,
    input_chars: int,
    duration_seconds: float | None,
    cfg: dict[str, Any] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    um = _field(response, "usage_metadata")
    # voices.create returns VoiceOutput.usage (interactions Usage) instead of usage_metadata
    vu = _field(response, "usage") if um is None else None

    if um is not None:
        prompt_tokens = _to_int(_field(um, "prompt_token_count"))
        candidates_tokens = _to_int(_field(um, "candidates_token_count"))
        thoughts_tokens = _to_int(_field(um, "thoughts_token_count"))
        total_tokens = _to_int(_field(um, "total_token_count"))
        details = _field(um, "candidates_tokens_details") or []
    elif vu is not None:
        prompt_tokens = _to_int(_field(vu, "total_input_tokens")) or _to_int(_field(vu, "initial_input_tokens"))
        candidates_tokens = _to_int(_field(vu, "total_output_tokens"))
        thoughts_tokens = _to_int(_field(vu, "total_thought_tokens"))
        total_tokens = _to_int(_field(vu, "total_tokens"))
        details = _field(vu, "output_tokens_by_modality") or []
    else:
        prompt_tokens = 0
        candidates_tokens = 0
        thoughts_tokens = 0
        total_tokens = 0
        details = []

    audio_from_details = 0
    other_output_from_details = 0
    for item in details:
        mod = str(_field(item, "modality", "") or "").upper()
        cnt = _to_int(_field(item, "token_count")) or _to_int(_field(item, "tokens"))
        if mod.endswith("AUDIO"):
            audio_from_details += cnt
        else:
            other_output_from_details += cnt

    estimated = False
    if audio_from_details > 0:
        output_audio_tokens = audio_from_details
        output_other_tokens = max(other_output_from_details, max(0, candidates_tokens - audio_from_details))
    elif candidates_tokens > 0:
        output_audio_tokens = candidates_tokens
        output_other_tokens = 0
    elif prompt_tokens > 0 or total_tokens > 0:
        # Voice creation / replication with real input tokens reported but 0 output audio tokens
        output_audio_tokens = 0
        output_other_tokens = 0
    else:
        estimated = True
        output_audio_tokens = int(round(max(0.0, float(duration_seconds or 0.0)) * AUDIO_TOKENS_PER_SECOND))
        output_other_tokens = 0
        if prompt_tokens == 0 and input_chars > 0:
            prompt_tokens = max(1, int(round(input_chars * 0.6)))

    if total_tokens == 0:
        total_tokens = prompt_tokens + output_audio_tokens + output_other_tokens + thoughts_tokens

    pricing = _resolve_model_pricing(model, cfg=cfg, now=now)
    input_cost = (prompt_tokens / 1_000_000.0) * pricing["input_text_per_1m"]
    output_audio_cost = (output_audio_tokens / 1_000_000.0) * pricing["output_audio_per_1m"]
    other_cost = ((output_other_tokens + thoughts_tokens) / 1_000_000.0) * pricing["input_text_per_1m"]
    cost_usd = round(input_cost + output_audio_cost + other_cost, 6)

    return {
        "prompt_tokens": prompt_tokens,
        "output_audio_tokens": output_audio_tokens,
        "output_other_tokens": output_other_tokens,
        "thoughts_tokens": thoughts_tokens,
        "total_tokens": total_tokens,
        "estimated": estimated,
        "input_chars": max(0, int(input_chars)),
        "duration_seconds": round(float(duration_seconds), 2) if duration_seconds is not None else 0.0,
        "cost_usd": cost_usd,
        "pricing": {
            "input_text_per_1m": pricing["input_text_per_1m"],
            "output_audio_per_1m": pricing["output_audio_per_1m"],
            "rate_tier": pricing["rate_tier"],
            "fallback": pricing["fallback"],
        },
    }


def _read_usage_entries(log_path: Path) -> list[dict[str, Any]]:
    if not log_path.exists():
        return []
    entries: list[dict[str, Any]] = []
    try:
        with log_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                s = line.strip()
                if not s:
                    continue
                try:
                    obj = json.loads(s)
                    if isinstance(obj, dict):
                        entries.append(obj)
                except json.JSONDecodeError:
                    continue
    except OSError:
        return []
    return entries


def _append_usage_entry(log_path: Path, entry: dict[str, Any]) -> None:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    safe_entry = {k: v for k, v in entry.items() if k not in ("api_key", "key", "raw_key")}
    with log_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(safe_entry, ensure_ascii=False) + "\n")


def _parse_entry_dt(ts: Any) -> datetime | None:
    if not isinstance(ts, str) or not ts.strip():
        return None
    s = ts.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone()
    except ValueError:
        return None


def _entry_in_period(entry: dict[str, Any], period: str, now_local: datetime) -> bool:
    if period == "all":
        return True
    dt = _parse_entry_dt(entry.get("ts"))
    if dt is None:
        return False
    if period == "today":
        return dt.date() == now_local.date()
    if period == "month":
        return dt.year == now_local.year and dt.month == now_local.month
    return True


def _compute_budget_status(
    *,
    configured: bool,
    total_spent_usd: float,
    budget_usd: float | None,
    warn_ratio: float,
) -> tuple[str, float | None, float | None, str | None]:
    if budget_usd is not None and budget_usd > 0:
        remaining = round(budget_usd - total_spent_usd, 6)
        pct = round((total_spent_usd / budget_usd) * 100.0, 2)
    else:
        remaining = None
        pct = None

    if not configured:
        return "unconfigured", remaining, pct, None
    if budget_usd is None or budget_usd <= 0:
        return "unlimited", remaining, pct, None
    if total_spent_usd >= budget_usd:
        return (
            "exhausted",
            remaining,
            pct,
            f"Budget exhausted ({total_spent_usd:.4f}/{budget_usd:.2f} USD, {pct:.1f}%).",
        )
    if total_spent_usd >= budget_usd * warn_ratio:
        return (
            "warning",
            remaining,
            pct,
            f"Budget usage reached {pct:.1f}% ({total_spent_usd:.4f}/{budget_usd:.2f} USD, remaining {remaining:.4f} USD).",
        )
    return "ok", remaining, pct, None


def _summarize_key_ledger(
    cfg: dict[str, Any],
    *,
    period: str = "all",
    key_filter: str | None = None,
    recent_limit: int = 10,
    now_local: datetime | None = None,
) -> dict[str, Any]:
    now_dt = now_local or datetime.now().astimezone()
    log_path = _get_usage_log_path(cfg)
    entries = _read_usage_entries(log_path)
    profiles = _list_key_profiles(cfg)
    active_prof = _resolve_key_profile(cfg, allow_missing=True)
    active_name = active_prof["name"] if active_prof else (str(cfg.get("active_key") or "").strip() or None)

    profile_map: dict[str, dict[str, Any]] = {p["name"]: p for p in profiles}
    # Ensure any extra key_name seen in usage log or active env profile is also represented
    if active_prof and active_prof["name"] not in profile_map:
        profile_map[active_prof["name"]] = active_prof
    for e in entries:
        if e.get("entry_type", "api_call") != "api_call":
            continue
        kn = str(e.get("key_name") or "default").strip() or "default"
        if kn not in profile_map:
            profile_map[kn] = {
                "name": kn,
                "label": kn,
                "key": "",
                "configured": False,
                "preview": "",
                "fingerprint": str(e.get("key_fingerprint") or ""),
                "budget_usd": None,
                "initial_spent_usd": 0.0,
                "warn_ratio": DEFAULT_WARN_RATIO,
                "source": "usage_log_only",
            }

    if key_filter:
        kf = key_filter.strip()
        if kf not in profile_map:
            known = ", ".join(profile_map.keys()) or "(none)"
            raise ValueError(f"Unknown API key profile '{kf}'. Available profiles: {known}.")
        target_names = [kf]
    else:
        target_names = list(profile_map.keys())

    # Lifetime tracked spend per key (only real api_call entries; historical_wav_archive is not double-counted)
    lifetime_by_key: dict[str, float] = {n: 0.0 for n in profile_map}
    period_stats: dict[str, dict[str, Any]] = {
        n: {
            "calls": 0,
            "input_chars": 0,
            "duration_seconds": 0.0,
            "prompt_tokens": 0,
            "output_audio_tokens": 0,
            "total_tokens": 0,
            "cost_usd": 0.0,
            "by_model": {},
        }
        for n in profile_map
    }
    hist_summary = {
        "count": 0,
        "tts_count": 0,
        "voice_sample_count": 0,
        "total_duration_seconds": 0.0,
        "estimated_audio_tokens": 0,
        "estimated_cost_usd": 0.0,
        "included_in_initial_baseline": True,
        "files": [],
    }
    filtered_calls: list[dict[str, Any]] = []

    for e in entries:
        etype = str(e.get("entry_type") or "api_call")
        kn = str(e.get("key_name") or "default").strip() or "default"
        if etype == "historical_wav_archive":
            if key_filter and kn != key_filter.strip():
                continue
            dur = float(e.get("duration_seconds") or 0.0)
            toks = _to_int(e.get("output_audio_tokens"))
            cost = float(e.get("cost_usd") or 0.0)
            kind = str(e.get("wav_kind") or "")
            hist_summary["count"] += 1
            if kind == "voice_sample":
                hist_summary["voice_sample_count"] += 1
            else:
                hist_summary["tts_count"] += 1
            hist_summary["total_duration_seconds"] += dur
            hist_summary["estimated_audio_tokens"] += toks
            hist_summary["estimated_cost_usd"] += cost
            hist_summary["files"].append({
                "file": e.get("file_name"),
                "key_name": kn,
                "wav_kind": kind or "tts",
                "duration_seconds": round(dur, 2),
                "estimated_audio_tokens": toks,
                "estimated_cost_usd": round(cost, 6),
            })
            continue

        if etype != "api_call":
            continue

        cost = float(e.get("cost_usd") or 0.0)
        lifetime_by_key[kn] = lifetime_by_key.get(kn, 0.0) + cost

        if _entry_in_period(e, period, now_dt):
            st = period_stats[kn]
            st["calls"] += 1
            st["input_chars"] += _to_int(e.get("input_chars"))
            st["duration_seconds"] += float(e.get("duration_seconds") or 0.0)
            st["prompt_tokens"] += _to_int(e.get("prompt_tokens"))
            st["output_audio_tokens"] += _to_int(e.get("output_audio_tokens"))
            st["total_tokens"] += _to_int(e.get("total_tokens"))
            st["cost_usd"] += cost
            mname = str(e.get("model") or "unknown")
            mst = st["by_model"].setdefault(mname, {"calls": 0, "duration_seconds": 0.0, "total_tokens": 0, "cost_usd": 0.0})
            mst["calls"] += 1
            mst["duration_seconds"] = round(mst["duration_seconds"] + float(e.get("duration_seconds") or 0.0), 2)
            mst["total_tokens"] += _to_int(e.get("total_tokens"))
            mst["cost_usd"] = round(mst["cost_usd"] + cost, 6)
            if kn in target_names:
                filtered_calls.append(e)

    hist_summary["total_duration_seconds"] = round(hist_summary["total_duration_seconds"], 2)
    hist_summary["estimated_cost_usd"] = round(hist_summary["estimated_cost_usd"], 6)

    per_key_out: dict[str, dict[str, Any]] = {}
    tot_calls = 0
    tot_chars = 0
    tot_dur = 0.0
    tot_prompt = 0
    tot_audio = 0
    tot_tokens = 0
    tot_period_cost = 0.0
    tot_initial = 0.0
    tot_tracked = 0.0
    tot_spent = 0.0
    tot_budget = 0.0
    has_any_budget = False
    cfg_budget = 0.0
    cfg_spent = 0.0
    has_cfg_budget = False

    for name in target_names:
        prof = profile_map[name]
        tracked_all = round(lifetime_by_key.get(name, 0.0), 6)
        initial = round(float(prof.get("initial_spent_usd") or 0.0), 6)
        total_spent = round(initial + tracked_all, 6)
        budget_usd = prof.get("budget_usd")
        status_str, remaining, pct, warn_msg = _compute_budget_status(
            configured=bool(prof.get("configured")),
            total_spent_usd=total_spent,
            budget_usd=budget_usd,
            warn_ratio=float(prof.get("warn_ratio") or DEFAULT_WARN_RATIO),
        )
        pst = period_stats[name]
        per_key_out[name] = {
            "name": name,
            "label": prof.get("label") or name,
            "configured": bool(prof.get("configured")),
            "active": name == active_name,
            "preview": prof.get("preview") or "",
            "fingerprint": prof.get("fingerprint") or "",
            "budget_usd": budget_usd,
            "initial_spent_usd": initial,
            "tracked_spent_usd": tracked_all,
            "total_spent_usd": total_spent,
            "remaining_usd": remaining,
            "usage_percent": pct,
            "warn_ratio": float(prof.get("warn_ratio") or DEFAULT_WARN_RATIO),
            "budget_status": status_str,
            **({"budget_warning": warn_msg} if warn_msg else {}),
            "period_calls": pst["calls"],
            "period_chars": pst["input_chars"],
            "period_duration_seconds": round(pst["duration_seconds"], 2),
            "period_prompt_tokens": pst["prompt_tokens"],
            "period_audio_tokens": pst["output_audio_tokens"],
            "period_total_tokens": pst["total_tokens"],
            "period_cost_usd": round(pst["cost_usd"], 6),
            "by_model": pst["by_model"],
        }

        tot_calls += pst["calls"]
        tot_chars += pst["input_chars"]
        tot_dur += pst["duration_seconds"]
        tot_prompt += pst["prompt_tokens"]
        tot_audio += pst["output_audio_tokens"]
        tot_tokens += pst["total_tokens"]
        tot_period_cost += pst["cost_usd"]
        tot_initial += initial
        tot_tracked += tracked_all
        tot_spent += total_spent
        if budget_usd is not None and budget_usd > 0:
            has_any_budget = True
            tot_budget += budget_usd
            if prof.get("configured"):
                has_cfg_budget = True
                cfg_budget += budget_usd
                cfg_spent += total_spent

    limit = max(0, min(int(recent_limit), 100))
    recent = filtered_calls[-limit:] if limit > 0 else []

    return {
        "period": period,
        "active_key": active_name,
        "usage_log_path": str(log_path),
        "per_key": per_key_out,
        "totals": {
            "period_calls": tot_calls,
            "period_chars": tot_chars,
            "period_duration_seconds": round(tot_dur, 2),
            "period_prompt_tokens": tot_prompt,
            "period_audio_tokens": tot_audio,
            "period_total_tokens": tot_tokens,
            "period_cost_usd": round(tot_period_cost, 6),
            "initial_spent_usd": round(tot_initial, 6),
            "tracked_spent_usd": round(tot_tracked, 6),
            "total_spent_usd": round(tot_spent, 6),
            "total_budget_usd": round(tot_budget, 2) if has_any_budget else None,
            "total_remaining_usd": round(tot_budget - tot_spent, 6) if has_any_budget else None,
            "configured_budget_usd": round(cfg_budget, 2) if has_cfg_budget else None,
            "configured_remaining_usd": round(cfg_budget - cfg_spent, 6) if has_cfg_budget else None,
        },
        "historical_wav_archive": hist_summary,
        "recent_calls": recent,
    }


def _get_profile_spend_snapshot(cfg: dict[str, Any], profile: dict[str, Any]) -> dict[str, Any]:
    log_path = _get_usage_log_path(cfg)
    entries = _read_usage_entries(log_path)
    pname = profile["name"]
    tracked = sum(
        float(e.get("cost_usd") or 0.0)
        for e in entries
        if str(e.get("entry_type") or "api_call") == "api_call"
        and (str(e.get("key_name") or "default").strip() or "default") == pname
    )
    tracked = round(tracked, 6)
    initial = round(float(profile.get("initial_spent_usd") or 0.0), 6)
    total_spent = round(initial + tracked, 6)
    budget_usd = profile.get("budget_usd")
    warn_ratio = float(profile.get("warn_ratio") or DEFAULT_WARN_RATIO)
    status_str, remaining, pct, warn_msg = _compute_budget_status(
        configured=bool(profile.get("configured", True)),
        total_spent_usd=total_spent,
        budget_usd=budget_usd,
        warn_ratio=warn_ratio,
    )
    return {
        "key_name": pname,
        "key_label": profile.get("label") or pname,
        "initial_spent_usd": initial,
        "tracked_spent_usd": tracked,
        "total_spent_usd": total_spent,
        "budget_usd": budget_usd,
        "remaining_usd": remaining,
        "usage_percent": pct,
        "warn_ratio": warn_ratio,
        "budget_status": status_str,
        "budget_warning": warn_msg,
    }


def _is_rate_limit_429_error(exc: Exception) -> bool:
    code = getattr(exc, "code", None)
    status_code = getattr(exc, "status_code", None)
    if code == 429 or status_code == 429:
        return True
    status = str(getattr(exc, "status", "") or "").upper()
    if "RESOURCE_EXHAUSTED" in status:
        return True
    msg = str(exc)
    return bool(re.search(r"\b429\b|RESOURCE_EXHAUSTED|rate[ _-]?limit|quota[ _-]?exceeded", msg, flags=re.IGNORECASE))


def _check_budget_before_call(cfg: dict[str, Any], profile: dict[str, Any] | None, *, ignore_budget: bool) -> None:
    if ignore_budget or not profile or not profile.get("configured"):
        return
    budget_usd = profile.get("budget_usd")
    if budget_usd is None or budget_usd <= 0:
        return
    snap = _get_profile_spend_snapshot(cfg, profile)
    if snap["total_spent_usd"] >= budget_usd:
        raise RuntimeError(
            f"Budget limit reached for API key '{profile['name']}' "
            f"({snap['total_spent_usd']:.4f}/{budget_usd:.2f} USD spent). "
            f"Use tts_switch_key to switch to another configured key, increase budget_usd in {CONFIG_PATH}, "
            f"or pass ignore_budget=true to override."
        )


def _call_with_failover(
    cfg: dict[str, Any],
    *,
    requested_key_name: str | None,
    ignore_budget: bool,
    call_fn: Any,
) -> tuple[Any, dict[str, Any] | None, str | None]:
    explicit_key = str(requested_key_name or "").strip() or None
    primary = _resolve_key_profile(cfg, key_name=explicit_key, allow_missing=True)

    # Enforce budget limit BEFORE making any API call
    _check_budget_before_call(cfg, primary, ignore_budget=ignore_budget)

    auto_failover = bool(cfg.get("auto_failover_on_429", True)) and explicit_key is None
    candidates: list[tuple[dict[str, Any] | None, bool]] = [(primary, explicit_key is not None)]
    if auto_failover and primary and primary.get("configured"):
        for prof in _list_key_profiles(cfg):
            if not prof["configured"] or prof["name"] == primary["name"]:
                continue
            if not ignore_budget and prof.get("budget_usd") and prof["budget_usd"] > 0:
                snap = _get_profile_spend_snapshot(cfg, prof)
                if snap["total_spent_usd"] >= prof["budget_usd"]:
                    continue
            candidates.append((prof, True))

    last_exc: Exception | None = None
    first_name = primary["name"] if primary else None
    for idx, (prof, use_explicit_key) in enumerate(candidates):
        client = _make_client_for_profile(cfg, prof, is_override_or_failover=use_explicit_key)
        try:
            res = call_fn(client)
            failover_from = first_name if (idx > 0 and first_name) else None
            return res, prof, failover_from
        except Exception as exc:
            last_exc = exc
            if idx + 1 < len(candidates) and _is_rate_limit_429_error(exc):
                continue
            raise
    assert last_exc is not None
    raise last_exc


def _record_and_format_usage(
    cfg: dict[str, Any],
    profile: dict[str, Any] | None,
    *,
    tool_name: str,
    model: str,
    response: Any,
    input_chars: int,
    duration_seconds: float | None,
    output_path: str | None = None,
    failover_from: str | None = None,
    meta_extra: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], str | None]:
    now_utc = datetime.now(timezone.utc)
    metrics = _extract_usage_metrics(
        response,
        model=model,
        input_chars=input_chars,
        duration_seconds=duration_seconds,
        cfg=cfg,
        now=now_utc,
    )
    key_name = profile["name"] if profile else "default"
    key_label = (profile.get("label") or key_name) if profile else "default"
    fingerprint = profile.get("fingerprint", "") if profile else ""

    entry: dict[str, Any] = {
        "ts": now_utc.isoformat().replace("+00:00", "Z"),
        "entry_type": "api_call",
        "tool": tool_name,
        "key_name": key_name,
        "key_fingerprint": fingerprint,
        "model": model,
        "input_chars": metrics["input_chars"],
        "duration_seconds": metrics["duration_seconds"],
        "prompt_tokens": metrics["prompt_tokens"],
        "output_audio_tokens": metrics["output_audio_tokens"],
        "output_other_tokens": metrics["output_other_tokens"],
        "thoughts_tokens": metrics["thoughts_tokens"],
        "total_tokens": metrics["total_tokens"],
        "estimated": metrics["estimated"],
        "cost_usd": metrics["cost_usd"],
        "rate_tier": metrics["pricing"]["rate_tier"],
    }
    if output_path:
        entry["file_name"] = Path(output_path).name
        entry["output_path"] = str(output_path)
    if failover_from:
        entry["failover_from"] = failover_from
    if isinstance(meta_extra, dict):
        for k, v in meta_extra.items():
            if v is not None and k not in entry and k not in ("api_key", "key", "raw_key"):
                if isinstance(v, str) and not v.strip():
                    continue
                entry[k] = v

    log_path = _get_usage_log_path(cfg)
    _append_usage_entry(log_path, entry)

    effective_prof = profile or {
        "name": key_name,
        "label": key_label,
        "configured": True,
        "budget_usd": None,
        "initial_spent_usd": 0.0,
        "warn_ratio": DEFAULT_WARN_RATIO,
    }
    snap = _get_profile_spend_snapshot(cfg, effective_prof)
    usage_out: dict[str, Any] = {
        "key_name": key_name,
        "key_label": key_label,
        "model": model,
        "input_chars": metrics["input_chars"],
        "duration_seconds": metrics["duration_seconds"],
        "prompt_tokens": metrics["prompt_tokens"],
        "output_audio_tokens": metrics["output_audio_tokens"],
        "total_tokens": metrics["total_tokens"],
        "estimated": metrics["estimated"],
        "cost_usd": metrics["cost_usd"],
        "key_total_spent_usd": snap["total_spent_usd"],
        "key_budget_usd": snap["budget_usd"],
        "key_remaining_usd": snap["remaining_usd"],
        "key_usage_percent": snap["usage_percent"],
        "budget_status": snap["budget_status"],
    }
    if failover_from:
        usage_out["failover_from"] = failover_from
    warn_msg = snap["budget_warning"]
    if warn_msg:
        usage_out["budget_warning"] = warn_msg
    return usage_out, warn_msg


def _is_v38_or_newer(model: str) -> bool:
    m = model.lower()
    return "3.8" in m or "4." in m


def _normalize_voice_id(voice: str) -> str:
    v = voice.strip()
    if v.startswith("voices/"):
        v = v.removeprefix("voices/")
    return v


def _build_voice_config(voice: str, *, model: str = DEFAULT_MODEL, multi_speaker: bool = False) -> types.VoiceConfig:
    v = _normalize_voice_id(voice)
    if v.startswith(("voice_", "voicekey_")):
        return types.VoiceConfig(voice=v)
    if _is_v38_or_newer(model) and not multi_speaker:
        # On 3.8+ single-speaker synthesis, VoiceConfig(voice=...) seamlessly accepts
        # 30 studio prebuilt voices, Extended Voice Library IDs, and custom voice_... IDs.
        return types.VoiceConfig(voice=v)
    if v.lower() not in PREBUILT_VOICE_NAMES and not multi_speaker:
        return types.VoiceConfig(voice=v)
    return types.VoiceConfig(prebuilt_voice_config=types.PrebuiltVoiceConfig(voice_name=v))


def _parse_text_normalization(raw: Any) -> types.TextNormalization | None:
    if raw is None:
        return None
    s = str(raw).strip().upper()
    if not s:
        return None
    allowed = {"AUTO", "ENABLED", "DISABLED"}
    if s not in allowed:
        raise ValueError(f"Invalid text_normalization '{raw}'. Expected one of: AUTO, ENABLED, DISABLED.")
    return getattr(types.TextNormalization, s)


def _parse_pitch_shift(raw: Any) -> float | None:
    if raw is None:
        return None
    if isinstance(raw, str) and not raw.strip():
        return None
    if isinstance(raw, bool):
        raise ValueError(f"Invalid pitch_shift '{raw}'. Expected a finite number between 0.5 and 2.0 (default: 1.0).")
    try:
        val = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"Invalid pitch_shift '{raw}'. Expected a finite number between 0.5 and 2.0 (default: 1.0; recommended youthful shift: 1.10)."
        ) from exc
    if not math.isfinite(val) or val < 0.5 or val > 2.0:
        raise ValueError(
            f"Invalid pitch_shift '{raw}'. Expected a finite number between 0.5 and 2.0 (default: 1.0; recommended youthful shift: 1.10)."
        )
    if abs(val - 1.0) < 1e-6:
        return None
    return val


def _apply_pitch_shift(wav_path: Path, pitch_shift: float, *, ffmpeg_exe: str | None = None) -> dict[str, Any]:
    ffmpeg_bin = ffmpeg_exe or shutil.which("ffmpeg")
    if not ffmpeg_bin:
        raise RuntimeError("ffmpeg not found in PATH; cannot apply pitch_shift via rubberband.")
    if not wav_path.exists():
        raise FileNotFoundError(f"WAV file not found for pitch_shift: {wav_path}")

    fd, tmp_name = tempfile.mkstemp(prefix=f".{wav_path.stem}_pitch_", suffix=".wav", dir=str(wav_path.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        cmd = [
            ffmpeg_bin,
            "-y",
            "-v",
            "error",
            "-i",
            str(wav_path),
            "-af",
            f"rubberband=pitch={pitch_shift:.6g}",
            "-c:a",
            "pcm_s16le",
            str(tmp_path),
        ]
        run_kwargs: dict[str, Any] = {
            "capture_output": True,
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
            "timeout": 120,
        }
        if sys.platform == "win32":
            run_kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        proc = subprocess.run(cmd, **run_kwargs)
        if proc.returncode != 0 or not tmp_path.exists() or tmp_path.stat().st_size == 0:
            err_detail = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()
            raise RuntimeError(f"ffmpeg rubberband pitch_shift={pitch_shift} failed: {err_detail}")
        os.replace(tmp_path, wav_path)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass

    duration_sec = sample_rate = channels = None
    try:
        with wave.open(str(wav_path), "rb") as wf:
            sample_rate = wf.getframerate()
            channels = wf.getnchannels()
            duration_sec = round(wf.getnframes() / float(sample_rate), 2) if sample_rate else None
    except Exception:
        pass

    return {
        "bytes": wav_path.stat().st_size,
        "duration_seconds": duration_sec,
        "sample_rate_hz": sample_rate,
        "channels": channels,
        "pitch_shift": round(pitch_shift, 4),
        "pitch_shifted": True,
    }


def _normalize_str_list(val: Any) -> list[str] | None:
    if val is None:
        return None
    if isinstance(val, str):
        items = [x.strip() for x in val.split(",") if x.strip()]
        return items or None
    if isinstance(val, (list, tuple, set)):
        items = [str(x).strip() for x in val if str(x).strip()]
        return items or None
    s = str(val).strip()
    return [s] if s else None


def _build_legacy_tts_prompt(text: str, style: str) -> str:
    if re.search(r"####\s*TRANSCRIPT", text, flags=re.IGNORECASE):
        return text
    if style:
        return f"Synthesize speech in this style ({style}). Speak ONLY the transcript below.\n#### TRANSCRIPT\n{text}"
    return text


def _format_voice_output(v: Any) -> dict[str, Any]:
    expire = getattr(v, "expire_time", None)
    if isinstance(expire, datetime):
        expire = expire.isoformat()
    prompted = getattr(v, "prompted", None)
    prompted_dict = None
    if prompted is not None:
        prompted_dict = {
            "input": getattr(prompted, "input", None),
            "base_voice": getattr(prompted, "base_voice", None),
        }
        prompted_dict = {k: val for k, val in prompted_dict.items() if val is not None} or None

    raw = {
        "id": getattr(v, "id", None),
        "key": getattr(v, "key", None),
        "display_name": getattr(v, "display_name", None),
        "type": getattr(v, "type", None),
        "gender": getattr(v, "gender", None),
        "pitch": getattr(v, "pitch", None),
        "persona": getattr(v, "persona", None),
        "accent": getattr(v, "accent", None),
        "context": getattr(v, "context", None),
        "description": getattr(v, "description", None),
        "language_code": getattr(v, "language_code", None),
        "region_code": getattr(v, "region_code", None),
        "model": getattr(v, "model", None),
        "expire_time": expire,
        "prompted": prompted_dict,
    }
    return {k: val for k, val in raw.items() if val is not None}


def _extract_audio_bytes(response: Any) -> tuple[bytes, str]:
    chunks: list[bytes] = []
    mime_type = ""
    for cand in getattr(response, "candidates", None) or []:
        content = getattr(cand, "content", None)
        for part in getattr(content, "parts", None) or []:
            inline = getattr(part, "inline_data", None)
            if inline and getattr(inline, "data", None):
                data = inline.data
                if isinstance(data, str):
                    data = base64.b64decode(data)
                chunks.append(bytes(data))
                if not mime_type and getattr(inline, "mime_type", None):
                    mime_type = str(inline.mime_type)
    if not chunks:
        raise RuntimeError("API returned no audio data in response candidates.")
    return b"".join(chunks), mime_type


def _save_wav(raw_bytes: bytes, mime_type: str, out_path: Path) -> dict[str, Any]:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    if raw_bytes[:4] == b"RIFF" and raw_bytes[8:12] == b"WAVE":
        out_path.write_bytes(raw_bytes)
    else:
        rate = 24000
        m = re.search(r"rate=(\d+)", mime_type or "")
        if m:
            rate = int(m.group(1))
        with wave.open(str(out_path), "wb") as wf:
            wf.setnchannels(1)
            wf.setsampwidth(2)
            wf.setframerate(rate)
            wf.writeframes(raw_bytes)

    duration_sec = sample_rate = channels = None
    try:
        with wave.open(str(out_path), "rb") as wf:
            sample_rate = wf.getframerate()
            channels = wf.getnchannels()
            duration_sec = round(wf.getnframes() / float(sample_rate), 2) if sample_rate else None
    except Exception:
        pass

    return {
        "output_path": str(out_path),
        "bytes": out_path.stat().st_size,
        "duration_seconds": duration_sec,
        "sample_rate_hz": sample_rate,
        "channels": channels,
        "source_mime_type": mime_type or "audio/wav",
    }


def _save_sample_audio(cfg: dict[str, Any], sample_audio: Any, prefix: str, output_path: str | None) -> dict[str, Any] | None:
    if sample_audio is None:
        return None
    data = getattr(sample_audio, "data", None)
    if data is None and isinstance(sample_audio, dict):
        data = sample_audio.get("data")
    if not data:
        return None
    mime_type = getattr(sample_audio, "mime_type", None) or (
        sample_audio.get("mime_type") if isinstance(sample_audio, dict) else ""
    ) or "audio/wav"
    if isinstance(data, str):
        raw_bytes = base64.b64decode(data)
    else:
        raw_bytes = bytes(data)
    mime_lower = str(mime_type).lower()
    is_wav_or_pcm = (
        (raw_bytes[:4] == b"RIFF" and raw_bytes[8:12] == b"WAVE")
        or "wav" in mime_lower
        or "pcm" in mime_lower
        or "l16" in mime_lower
    )
    if is_wav_or_pcm:
        return _save_wav(raw_bytes, str(mime_type), _resolve_out_path(cfg, prefix, output_path))
    ext = ".mp3" if "mpeg" in mime_lower or "mp3" in mime_lower else ".ogg" if "ogg" in mime_lower else ".bin"
    if output_path and output_path.strip():
        out_p = Path(output_path.strip())
        if not out_p.is_absolute():
            out_p = _get_output_dir(cfg) / out_p
    else:
        ts = datetime.now().strftime("%Y%m%d_%H%M%S_%f")[:-3]
        out_p = _get_output_dir(cfg) / f"{prefix}_{ts}{ext}"
    out_p.parent.mkdir(parents=True, exist_ok=True)
    out_p.write_bytes(raw_bytes)
    return {
        "output_path": str(out_p),
        "bytes": out_p.stat().st_size,
        "source_mime_type": str(mime_type),
    }


def _resolve_out_path(cfg: dict[str, Any], prefix: str, output_path: str | None) -> Path:
    if output_path and output_path.strip():
        p = Path(output_path.strip())
        if not p.is_absolute():
            p = _get_output_dir(cfg) / p
        return p if p.suffix.lower() == ".wav" else p.with_suffix(".wav")
    ts = datetime.now().strftime("%Y%m%d_%H%M%S_%f")[:-3]
    return _get_output_dir(cfg) / f"{prefix}_{ts}.wav"


def _tool_status() -> dict[str, Any]:
    cfg = _load_config()
    active_prof = _resolve_key_profile(cfg, allow_missing=True)
    key = active_prof["key"] if (active_prof and active_prof.get("configured")) else ""
    masked = _mask_api_key(key)
    ledger = _summarize_key_ledger(cfg, period="month", recent_limit=0)
    keys_summary = [
        {
            "name": v["name"],
            "label": v["label"],
            "configured": v["configured"],
            "active": v["active"],
            "preview": v["preview"],
            "budget_usd": v["budget_usd"],
            "initial_spent_usd": v["initial_spent_usd"],
            "tracked_spent_usd": v["tracked_spent_usd"],
            "total_spent_usd": v["total_spent_usd"],
            "remaining_usd": v["remaining_usd"],
            "usage_percent": v["usage_percent"],
            "budget_status": v["budget_status"],
            "month_cost_usd": v["period_cost_usd"],
            **({"budget_warning": v["budget_warning"]} if v.get("budget_warning") else {}),
        }
        for v in ledger["per_key"].values()
    ]
    return {
        "api_key_configured": bool(key),
        "api_key_preview": masked,
        "active_key": active_prof["name"] if active_prof else (str(cfg.get("active_key") or "").strip() or None),
        "auto_failover_on_429": bool(cfg.get("auto_failover_on_429", True)),
        "config_path": str(CONFIG_PATH),
        "usage_log_path": str(_get_usage_log_path(cfg)),
        "default_model": cfg.get("default_model") or DEFAULT_MODEL,
        "default_voice": cfg.get("default_voice") or DEFAULT_VOICE,
        "proxy_url": _get_proxy_url(cfg),
        "output_dir": str(_get_output_dir(cfg)),
        "google_genai_version": getattr(genai, "__version__", "unknown"),
        "keys": keys_summary,
        "budget_totals": {
            "total_budget_usd": ledger["totals"]["total_budget_usd"],
            "total_spent_usd": ledger["totals"]["total_spent_usd"],
            "total_remaining_usd": ledger["totals"]["total_remaining_usd"],
            "configured_budget_usd": ledger["totals"]["configured_budget_usd"],
            "configured_remaining_usd": ledger["totals"]["configured_remaining_usd"],
            "this_month_tracked_usd": ledger["totals"]["period_cost_usd"],
        },
    }


def _tool_usage(args: dict[str, Any]) -> dict[str, Any]:
    cfg = _load_config()
    period = str(args.get("period") or "all").strip().lower()
    if period not in ("all", "month", "today"):
        raise ValueError(f"Invalid period '{period}'. Expected one of: all, month, today.")
    key_name = (args.get("key_name") or "").strip() or None
    recent_limit = args.get("recent_limit")
    if recent_limit is None:
        recent_limit = 10
    return _summarize_key_ledger(cfg, period=period, key_filter=key_name, recent_limit=int(recent_limit))


def _tool_switch_key(args: dict[str, Any]) -> dict[str, Any]:
    target = str(args.get("key_name") or "").strip()
    if not target:
        raise ValueError("Missing required parameter: key_name")
    cfg = _load_config()
    raw_keys = cfg.get("api_keys")
    if not isinstance(raw_keys, dict) or not raw_keys:
        raise ValueError(f"No multi-key 'api_keys' profiles defined in {CONFIG_PATH}.")
    profiles = {p["name"]: p for p in _list_key_profiles(cfg)}
    if target not in profiles:
        known = ", ".join(profiles.keys())
        raise ValueError(f"Unknown API key profile '{target}'. Available profiles: {known}.")
    prof = profiles[target]
    if not prof["configured"]:
        raise ValueError(
            f"Cannot switch to '{target}': API key is empty or unconfigured. "
            f"Please fill 'api_keys.{target}.key' in {CONFIG_PATH} first."
        )
    previous = str(cfg.get("active_key") or "").strip() or None
    cfg["active_key"] = target
    _save_config(cfg)
    snap = _get_profile_spend_snapshot(cfg, prof)
    return {
        "switched": True,
        "previous_key": previous,
        "active_key": target,
        "profile": {
            "name": target,
            "label": prof["label"],
            "configured": True,
            "preview": prof["preview"],
            "budget_usd": snap["budget_usd"],
            "total_spent_usd": snap["total_spent_usd"],
            "remaining_usd": snap["remaining_usd"],
            "usage_percent": snap["usage_percent"],
            "budget_status": snap["budget_status"],
        },
        "note": "Active key updated in config.json and takes effect immediately on the next call.",
    }


def _tool_list_models(args: dict[str, Any]) -> dict[str, Any]:
    cfg = _load_config()
    req_key = (args.get("key_name") or "").strip() or None
    prof = _resolve_key_profile(cfg, key_name=req_key, allow_missing=True)
    client = _make_client_for_profile(cfg, prof, is_override_or_failover=bool(req_key))
    show_all = bool(args.get("all_models", False))
    models = []
    for m in client.models.list():
        short = (getattr(m, "name", "") or "").removeprefix("models/")
        if not show_all and not any(k in short.lower() for k in ("tts", "audio", "lyria", "speech")):
            continue
        models.append({"name": short, "display_name": getattr(m, "display_name", None)})
    return {"count": len(models), "models": models}


def _tool_list_voices(args: dict[str, Any]) -> dict[str, Any]:
    search = (args.get("search") or "").strip()
    search_lower = search.lower()
    prebuilt = [
        v for v in PREBUILT_VOICES
        if not search_lower or search_lower in v["name"].lower() or search_lower in v["tone"].lower()
    ]
    out: dict[str, Any] = {"prebuilt_count": len(prebuilt), "prebuilt_voices": prebuilt}
    if args.get("include_library"):
        cfg = _load_config()
        req_key = (args.get("key_name") or "").strip() or None
        prof = _resolve_key_profile(cfg, key_name=req_key, allow_missing=True)
        client = _make_client_for_profile(cfg, prof, is_override_or_failover=bool(req_key))
        limit = max(1, min(int(args.get("limit") or 50), 1000))
        kwargs: dict[str, Any] = {"page_size": limit}
        if search:
            kwargs["search"] = search
        if args.get("page_token"):
            kwargs["page_token"] = str(args["page_token"]).strip()
        for arg_key, sdk_key in (
            ("language_code", "language_code"),
            ("gender", "gender"),
            ("pitch", "pitch"),
            ("persona", "persona"),
            ("accent", "accent"),
            ("contexts", "contexts"),
            ("region_code", "region_code"),
            ("voice_type", "type_"),
        ):
            vals = _normalize_str_list(args.get(arg_key))
            if vals:
                kwargs[sdk_key] = vals
        try:
            resp = client.voices.list(**kwargs)
            voices_seq = getattr(resp, "voices", None) or []
            lib = [_format_voice_output(v) for v in voices_seq[:limit]]
            out["library_count"] = len(lib)
            out["library_voices"] = lib
            next_token = getattr(resp, "next_page_token", None)
            if next_token:
                out["next_page_token"] = next_token
        except Exception as exc:
            out["library_error"] = str(exc)
    return out


def _tool_create_voice(args: dict[str, Any]) -> dict[str, Any]:
    cfg = _load_config()
    req_key = (args.get("key_name") or "").strip() or None
    prof = _resolve_key_profile(cfg, key_name=req_key, allow_missing=True)
    client = _make_client_for_profile(cfg, prof, is_override_or_failover=bool(req_key))
    prompt = str(args.get("prompt") or "").strip()
    if not prompt:
        raise ValueError("Missing required parameter: prompt")
    store = bool(args.get("store", True))
    prompted_payload: dict[str, Any] = {"input": prompt}
    base_voice = (args.get("base_voice") or "").strip()
    if base_voice:
        prompted_payload["base_voice"] = _normalize_voice_id(base_voice)

    voice_payload: dict[str, Any] = {
        "type": "prompted",
        "prompted": prompted_payload,
    }
    for field in (
        "display_name",
        "description",
        "language_code",
        "region_code",
        "gender",
        "pitch",
        "accent",
        "persona",
        "context",
        "model",
    ):
        val = args.get(field)
        if val is not None and str(val).strip():
            voice_payload[field] = str(val).strip()

    created = client.voices.create(voice=voice_payload, store=store)
    result = _format_voice_output(created)
    sample_audio = getattr(created, "sample_audio", None)
    result["has_sample_audio"] = bool(sample_audio and getattr(sample_audio, "data", None))
    saved_duration = 0.0
    saved_path = None
    if args.get("save_sample", True) and sample_audio is not None:
        prefix = f"voice_sample_{result.get('id') or 'custom'}"
        saved = _save_sample_audio(cfg, sample_audio, prefix, args.get("sample_output_path"))
        if saved:
            result["sample_audio_file"] = saved
            saved_duration = float(saved.get("duration_seconds") or 0.0)
            saved_path = saved.get("output_path")
    usage_out, warn_msg = _record_and_format_usage(
        cfg,
        prof,
        tool_name="tts_create_voice",
        model=str(result.get("model") or args.get("model") or DEFAULT_MODEL),
        response=created,
        input_chars=len(prompt),
        duration_seconds=saved_duration,
        output_path=saved_path,
        meta_extra={
            "voice": result.get("id"),
            "display_name": result.get("display_name") or args.get("display_name"),
            "language_code": result.get("language_code") or args.get("language_code"),
            "style": prompt,
            "base_voice": base_voice or None,
        },
    )
    result["usage"] = usage_out
    if warn_msg:
        result["budget_warning"] = warn_msg
    return result


_AUDIO_MIME_BY_EXT: dict[str, str] = {
    ".wav": "audio/wav",
    ".mp3": "audio/mpeg",
    ".mpeg": "audio/mpeg",
    ".ogg": "audio/ogg",
    ".opus": "audio/ogg",
    ".flac": "audio/flac",
    ".m4a": "audio/mp4",
    ".aac": "audio/aac",
    ".webm": "audio/webm",
}
MAX_CLONE_AUDIO_BYTES = 20 * 1024 * 1024


def _load_audio_data_param(raw_path: Any, *, field_name: str, mime_type_override: Any = None) -> tuple[dict[str, str], float]:
    path_str = str(raw_path or "").strip()
    if not path_str:
        raise ValueError(f"Missing required parameter: {field_name}")
    p = Path(path_str)
    if not p.exists() or not p.is_file():
        raise FileNotFoundError(f"Audio file not found for {field_name}: {p}")
    size = p.stat().st_size
    if size <= 0:
        raise ValueError(f"Audio file for {field_name} is empty: {p}")
    if size > MAX_CLONE_AUDIO_BYTES:
        raise ValueError(
            f"Audio file for {field_name} is too large ({size} bytes; max {MAX_CLONE_AUDIO_BYTES} bytes): {p}"
        )
    mime = str(mime_type_override or "").strip()
    if not mime:
        mime = _AUDIO_MIME_BY_EXT.get(p.suffix.lower(), "")
    if not mime:
        supported = ", ".join(sorted(_AUDIO_MIME_BY_EXT.keys()))
        raise ValueError(
            f"Cannot infer MIME type for {field_name} '{p.name}'. Provide an explicit mime_type or use one of: {supported}."
        )
    raw_bytes = p.read_bytes()
    duration_sec = 0.0
    if mime == "audio/wav" or p.suffix.lower() == ".wav":
        try:
            with wave.open(str(p), "rb") as wf:
                sr = wf.getframerate()
                duration_sec = round(wf.getnframes() / float(sr), 2) if sr else 0.0
        except Exception:
            duration_sec = 0.0
    return {"data": base64.b64encode(raw_bytes).decode("ascii"), "mime_type": mime}, duration_sec


def _tool_clone_voice(args: dict[str, Any]) -> dict[str, Any]:
    cfg = _load_config()
    # Fail fast on invalid/missing audio files BEFORE touching budget or API client
    source_audio, src_dur = _load_audio_data_param(
        args.get("source_audio_path"),
        field_name="source_audio_path",
        mime_type_override=args.get("source_mime_type"),
    )
    consent_audio, consent_dur = _load_audio_data_param(
        args.get("consent_audio_path"),
        field_name="consent_audio_path",
        mime_type_override=args.get("consent_mime_type"),
    )
    store = bool(args.get("store", True))
    req_key = (args.get("key_name") or "").strip() or None
    ignore_budget = bool(args.get("ignore_budget", False))

    voice_payload: dict[str, Any] = {
        "type": "replicated",
        "replicated": {
            "source_audio": source_audio,
            "consent_audio": consent_audio,
        },
    }
    for field in (
        "display_name",
        "description",
        "language_code",
        "region_code",
        "gender",
        "pitch",
        "accent",
        "persona",
        "context",
        "model",
    ):
        val = args.get(field)
        if val is not None and str(val).strip():
            voice_payload[field] = str(val).strip()

    created, used_profile, failover_from = _call_with_failover(
        cfg,
        requested_key_name=req_key,
        ignore_budget=ignore_budget,
        call_fn=lambda c: c.voices.create(voice=voice_payload, store=store),
    )
    result = _format_voice_output(created)
    result["store"] = store
    sample_audio = getattr(created, "sample_audio", None)
    result["has_sample_audio"] = bool(sample_audio and getattr(sample_audio, "data", None))
    saved_duration = 0.0
    saved_path = None
    if args.get("save_sample", True) and sample_audio is not None:
        prefix = f"voice_clone_{result.get('id') or 'stateless'}"
        saved = _save_sample_audio(cfg, sample_audio, prefix, args.get("sample_output_path"))
        if saved:
            result["sample_audio_file"] = saved
            saved_duration = float(saved.get("duration_seconds") or 0.0)
            saved_path = saved.get("output_path")

    effective_dur = saved_duration if saved_duration > 0 else round(src_dur + consent_dur, 2)
    usage_out, warn_msg = _record_and_format_usage(
        cfg,
        used_profile,
        tool_name="tts_clone_voice",
        model=str(result.get("model") or args.get("model") or DEFAULT_MODEL),
        response=created,
        input_chars=0,
        duration_seconds=effective_dur,
        output_path=saved_path,
        failover_from=failover_from,
    )
    result["usage"] = usage_out
    if warn_msg:
        result["budget_warning"] = warn_msg
    return result


def _tool_delete_voice(args: dict[str, Any]) -> dict[str, Any]:
    voice_id = _normalize_voice_id(str(args.get("voice_id") or ""))
    if not voice_id:
        raise ValueError("Missing required parameter: voice_id")
    cfg = _load_config()
    req_key = (args.get("key_name") or "").strip() or None
    prof = _resolve_key_profile(cfg, key_name=req_key, allow_missing=True)
    client = _make_client_for_profile(cfg, prof, is_override_or_failover=bool(req_key))
    client.voices.delete(id=voice_id)
    return {"deleted": True, "voice_id": voice_id}


def _tool_generate_speech(args: dict[str, Any]) -> dict[str, Any]:
    cfg = _load_config()
    text = str(args["text"])
    model = str(args.get("model") or cfg.get("default_model") or DEFAULT_MODEL).strip()
    raw_voice_arg = args.get("voice")
    raw_voice_str = str(raw_voice_arg).strip() if raw_voice_arg is not None else ""
    omit_voice = bool(args.get("omit_voice", False)) or (raw_voice_str.lower() in OMIT_VOICE_VALUES)
    voice: str | None = None if omit_voice else (raw_voice_str or str(cfg.get("default_voice") or DEFAULT_VOICE).strip())
    style = (args.get("style") or "").strip()
    language_code = (args.get("language_code") or "").strip() or None
    text_norm = _parse_text_normalization(args.get("text_normalization"))
    pitch_shift = _parse_pitch_shift(args.get("pitch_shift"))
    req_key = (args.get("key_name") or "").strip() or None
    ignore_budget = bool(args.get("ignore_budget", False))

    speech_kwargs: dict[str, Any] = {}
    if voice:
        speech_kwargs["voice_config"] = _build_voice_config(voice, model=model, multi_speaker=False)
    if language_code:
        speech_kwargs["language_code"] = language_code
    if text_norm is not None:
        speech_kwargs["text_normalization"] = text_norm

    gen_cfg = types.GenerateContentConfig(
        response_modalities=["AUDIO"],
        speech_config=types.SpeechConfig(**speech_kwargs),
        safety_settings=DEFAULT_SAFETY_SETTINGS,
    )
    if _is_v38_or_newer(model):
        part: dict[str, Any] = {"text": text}
        if style:
            part["speech_metadata"] = {"style": style}
        contents: Any = [{"role": "user", "parts": [part]}]
    else:
        contents = _build_legacy_tts_prompt(text, style)

    response, used_profile, failover_from = _call_with_failover(
        cfg,
        requested_key_name=req_key,
        ignore_budget=ignore_budget,
        call_fn=lambda c: c.models.generate_content(model=model, contents=contents, config=gen_cfg),
    )
    raw_bytes, mime_type = _extract_audio_bytes(response)
    out_path = _resolve_out_path(cfg, "tts", args.get("output_path"))
    meta = _save_wav(raw_bytes, mime_type, out_path)
    raw_duration = meta.get("duration_seconds")
    if pitch_shift is not None:
        meta.update(_apply_pitch_shift(out_path, pitch_shift))
    meta.update({"model": model, "voice": voice, "voice_omitted": omit_voice})
    if text_norm is not None:
        meta["text_normalization"] = text_norm.value

    usage_out, warn_msg = _record_and_format_usage(
        cfg,
        used_profile,
        tool_name="tts_generate_speech",
        model=model,
        response=response,
        input_chars=len(text) + len(style),
        duration_seconds=raw_duration,
        output_path=str(out_path),
        failover_from=failover_from,
        meta_extra={
            "voice": voice,
            "language_code": language_code,
            "style": style,
            "text": text,
            "pitch_shift": pitch_shift,
        },
    )
    meta["usage"] = usage_out
    if warn_msg:
        meta["budget_warning"] = warn_msg
    return meta


def _tool_generate_dialogue(args: dict[str, Any]) -> dict[str, Any]:
    cfg = _load_config()
    model = str(args.get("model") or cfg.get("default_model") or DEFAULT_MODEL).strip()
    language_code = (args.get("language_code") or "").strip() or None
    text_norm = _parse_text_normalization(args.get("text_normalization"))
    pitch_shift = _parse_pitch_shift(args.get("pitch_shift"))
    speakers, turns = args["speakers"], args["turns"]
    req_key = (args.get("key_name") or "").strip() or None
    ignore_budget = bool(args.get("ignore_budget", False))

    speaker_cfgs = [
        types.SpeakerVoiceConfig(
            speaker=str(s["name"]),
            voice_config=_build_voice_config(str(s["voice"]), model=model, multi_speaker=True),
        )
        for s in speakers
    ]
    speech_kwargs: dict[str, Any] = {
        "multi_speaker_voice_config": types.MultiSpeakerVoiceConfig(speaker_voice_configs=speaker_cfgs),
    }
    if language_code:
        speech_kwargs["language_code"] = language_code
    if text_norm is not None:
        speech_kwargs["text_normalization"] = text_norm

    gen_cfg = types.GenerateContentConfig(
        response_modalities=["AUDIO"],
        speech_config=types.SpeechConfig(**speech_kwargs),
        safety_settings=DEFAULT_SAFETY_SETTINGS,
    )
    if _is_v38_or_newer(model):
        parts = []
        for t in turns:
            meta_t: dict[str, Any] = {"speaker": str(t["speaker"])}
            if (t.get("style") or "").strip():
                meta_t["style"] = str(t["style"]).strip()
            parts.append({"text": str(t["text"]), "speech_metadata": meta_t})
        contents: Any = [{"role": "user", "parts": parts}]
    else:
        contents = "\n".join(
            f"{t['speaker']}: {('(' + t['style'].strip() + ') ') if (t.get('style') or '').strip() else ''}{t['text']}"
            for t in turns
        )

    response, used_profile, failover_from = _call_with_failover(
        cfg,
        requested_key_name=req_key,
        ignore_budget=ignore_budget,
        call_fn=lambda c: c.models.generate_content(model=model, contents=contents, config=gen_cfg),
    )
    raw_bytes, mime_type = _extract_audio_bytes(response)
    out_path = _resolve_out_path(cfg, "dialogue", args.get("output_path"))
    meta = _save_wav(raw_bytes, mime_type, out_path)
    raw_duration = meta.get("duration_seconds")
    if pitch_shift is not None:
        meta.update(_apply_pitch_shift(out_path, pitch_shift))
    meta.update({"model": model, "speaker_count": len(speakers), "turn_count": len(turns)})
    if text_norm is not None:
        meta["text_normalization"] = text_norm.value

    input_chars = sum(len(str(t.get("text") or "")) + len(str(t.get("style") or "")) for t in turns)
    usage_out, warn_msg = _record_and_format_usage(
        cfg,
        used_profile,
        tool_name="tts_generate_dialogue",
        model=model,
        response=response,
        input_chars=input_chars,
        duration_seconds=raw_duration,
        output_path=str(out_path),
        failover_from=failover_from,
        meta_extra={
            "language_code": language_code,
            "speakers": speakers,
            "turns": turns,
            "pitch_shift": pitch_shift,
        },
    )
    meta["usage"] = usage_out
    if warn_msg:
        meta["budget_warning"] = warn_msg
    return meta


def _handle(msg: dict[str, Any]) -> dict[str, Any] | None:
    req_id, method = msg.get("id"), msg.get("method", "")
    if req_id is None:
        return None
    if method == "initialize":
        proto = (msg.get("params") or {}).get("protocolVersion") or "2024-11-05"
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": proto,
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "google-aistudio-tts-mcp", "version": "1.3.0"},
            },
        }
    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}
    if method == "resources/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"resources": []}}
    if method == "prompts/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"prompts": []}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}
    if method == "tools/call":
        params = msg.get("params") or {}
        handlers = {
            "tts_status": lambda _a: _tool_status(),
            "tts_usage": _tool_usage,
            "tts_switch_key": _tool_switch_key,
            "tts_list_models": _tool_list_models,
            "tts_list_voices": _tool_list_voices,
            "tts_create_voice": _tool_create_voice,
            "tts_clone_voice": _tool_clone_voice,
            "tts_delete_voice": _tool_delete_voice,
            "tts_generate_speech": _tool_generate_speech,
            "tts_generate_dialogue": _tool_generate_dialogue,
        }
        name = params.get("name", "")
        try:
            if name not in handlers:
                raise KeyError(f"Unknown tool: {name}")
            data = handlers[name](params.get("arguments") or {})
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(data, indent=2, ensure_ascii=False)}],
                    "structuredContent": data,
                    "isError": False,
                },
            }
        except Exception as exc:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": f"Error: {exc}"}],
                    "isError": True,
                },
            }
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}


def main() -> None:
    if hasattr(sys.stdin, "reconfigure"):
        sys.stdin.reconfigure(encoding="utf-8")
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    for raw in sys.stdin:
        line = raw.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError as exc:
            sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": str(exc)}}) + "\n")
            sys.stdout.flush()
            continue
        if isinstance(msg, dict):
            resp = _handle(msg)
            if resp is not None:
                sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
                sys.stdout.flush()


if __name__ == "__main__":
    main()
