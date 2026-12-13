# 声明式 JSON 驱动 TTS 后台轮询队列使用手册（TTS_QUEUE_SCHEMA）

> **核心理念**：单句语音、多人多音色长剧、双耳立体声 ASMR、BGM/Foley 混音与批量音色试听均无需临时编写合成脚本——只需向 `<queue_dir>/pending/<job_id>.json` 原子写入纯 JSON 任务单，常驻守护 `tts_queue_daemon.py` 即可自动完成合成、响度均衡、混音、质检暂存与可选的下游消息队列保序投递，并写回完整回执。

---

## 一、目录状态机与配置项

- **守护程序**：`./tts_queue_daemon.py`（直接复用 `./server.py` 的 `config.json`、`usage_log.jsonl`、HTTP 代理与预算硬拦截）
- **命令行控制工具**：`./tts_ctl.py`（支持 `start` / `stop` / `status` / `list` / `inspect` / `validate` / `submit` / `approve` / `retry`）
- **常驻运行提示**：
  - 在进程管理器（如 systemd / Windows 服务管理器）中建议直接以 `python tts_queue_daemon.py --watch` 常驻托管；在终端手工启停可使用 `python tts_ctl.py start` 与 `python tts_ctl.py stop`。
  - 运行单测时请先切换至仓库根目录再执行 `python -m unittest -v test_tts_queue_daemon.py test_server.py`。
- **队列目录结构**（默认 `./tts_queue/`，可通过 `config.json -> queue_daemon.queue_dir` 或环境变量 `TTS_QUEUE_DIR` 自定义）：
  - `pending/`：投递新任务单（自动忽略 `.` / `_` 开头文件与 `*.tmp.json`）
  - `processing/`：守护原子认领执行（异常退出重启后自动恢复重入队，最多 2 次）
  - `ready_for_qc/`：`qc_mode="stage_for_qc"` 成品暂存区，含 `<job_id>.result.json`（输出路径、分段时长/音量/`silencedetect`/费用明细），供人工或自动化工作流复核
  - `done/`：已完成任务与 `<job_id>.result.json`（若启用 `dispatch`，含下游回执信息）
  - `failed/`：失败任务与 `<job_id>.error.json`（已合成好的原始分段保留在 `work/<job_id>/`，局部重试不重复计费）
  - `work/<job_id>/`：分段 `seg_XX_raw.wav` 与 `cache_manifest.json` SHA-256 签名缓存

---

## 二、`config.json -> queue_daemon` 配置说明

所有本机路径、自定义音色别名、跨 Key 429 容灾配对与日语易读错汉字修正表均在 `config.json` 的 `queue_daemon` 字段中声明（环境变量优先级高于配置文件）：

```json
{
  "queue_daemon": {
    "queue_dir": "./tts_queue",
    "output_dir": "./outputs",
    "dispatch_main_dir": "./dispatch_queue",
    "dispatch_group_bot_dir": "./dispatch_queue_group_bot",
    "qq_runtime_dir": "./dispatch_runtime",
    "dispatch_ctl_path": "./tools/dispatch_ctl.cjs",
    "wake_notify_script": "./tools/wake_session_notify.cjs",
    "notify": {
      "conversation_id": "",
      "events": ["ready_for_qc", "done", "failed"],
      "coalesce_ms": 800
    },
    "node_exe": "",
    "sfx_dir": "./sfx_lib",
    "ffmpeg_path": "",
    "ffprobe_path": "",
    "default_voice": "Leda",
    "default_key_name": "key1",
    "voice_aliases": {
      "heroine_main": {
        "key_name": "key1",
        "voice": "voice_example_k1_main",
        "label": "Heroine_Main_JP"
      },
      "heroine_whisper": {
        "key_name": "key2",
        "voice": "voice_example_k2_asmr",
        "label": "Heroine_Whisper_JP"
      }
    },
    "custom_voice_failover_pairs": [
      {
        "from_key": "key1",
        "from_voice": "voice_example_k1_main",
        "to_key": "key2",
        "to_voice": "voice_example_k2_backup"
      }
    ],
    "kanji_safe_fixes": {
      "琥珀": "こはく"
    }
  }
}
```

- **音色别名（`voice_aliases`）**：将易记角色别名自动映射到指定 `key_name` + `voice_*` ID，防止跨 Key 误传自定义音色导致 `404 NOT_FOUND`。也可直接在任务单中填写 `Leda`、`Despina`、`Achernar` 等 30 种官方预置音色或 `voice_*` 原始 ID。
- **跨 Key 定制音色 429 容灾（`custom_voice_failover_pairs`）**：当 `key1` 触发 `429 RESOURCE_EXHAUSTED` 时，自动切换到 `key2` 上预先配对的同风格 `voice_*` ID。

---

## 三、全场景 JSON 任务模板

### 模板 1：单句日语语音合成（`single`）
```json
{
  "job_id": "single_demo_01",
  "mode": "single",
  "qc_mode": "synthesize_only",
  "voice": "heroine_main",
  "language_code": "ja-JP",
  "style": "Bright, cheerful Japanese anime conversational tone, lively cadence.",
  "text": "<breath> おはよう！今日もいい天気だね、一緒に頑張ろうっ♪"
}
```

> 如需配合下游本地文件投递队列（如机器人发送守护），可选择性附加 `"qc_mode": "auto_send"` 与 `"dispatch"` 字段：
> ```json
> "dispatch": {
>   "queue": "group_bot",
>   "group_id": "20001",
>   "actor": "group_bot",
>   "at_users": ["10002"],
>   "reply_id": "90001",
>   "translation": "（日语语音翻译：早上好！今天天气真好呀，一起加油吧♪）"
> }
> ```

### 模板 2：多角色多音色长剧 + 立体声左右耳定位 + BGM/Foley 混音（`concat` + `stage_for_qc`）
```json
{
  "job_id": "multi_stereo_drama_01",
  "mode": "concat",
  "qc_mode": "stage_for_qc",
  "defaults": {
    "model": "gemini-3.8-flash-tts",
    "language_code": "ja-JP"
  },
  "audio": {
    "gap_ms": 150,
    "normalize": "safe_asmr",
    "vocal_preset": "asmr_dry",
    "sfx_preset": "midnight_whisper",
    "format": "mp3",
    "lead_in_ms": 400,
    "tail_pad_ms": 800
  },
  "qc_checks": {
    "max_segment_sec": 16,
    "max_total_sec": 70
  },
  "segments": [
    {
      "idx": 1,
      "role": "ayaka",
      "key_name": "key1",
      "voice": "Despina",
      "pan": "left",
      "style": "Mature, calm Japanese female narrator tone, warm gentle chuckle.",
      "text": "<giggle> こちら左チャンネルからのテスト音声です…♪"
    },
    {
      "idx": 2,
      "role": "kohaku",
      "voice": "heroine_main",
      "pan": "center",
      "gap_after_ms": 200,
      "style": "Bright, playful Japanese anime tone, light giggle.",
      "text": "<giggle> 真ん中からもはっきり聞こえるかな？"
    },
    {
      "idx": 3,
      "role": "shio",
      "voice": "heroine_whisper",
      "pan": "right",
      "style": "Close-mic ASMR whisper, velvety soft, gentle pacing.",
      "text": "<whispering> そして右の耳元で、そっとささやいているよ…♪"
    }
  ],
  "dispatch": {
    "queue": "main",
    "user_id": "10001",
    "send_as": "both",
    "translation": "（三人双耳立体声语音剧示例）"
  }
}
```
> **双耳立体声提示**：若下游 IM 语音条编码会压缩为单声道，可将 `dispatch.send_as` 设为 `"upload_file"` 或 `"both"`（语音条 + `.mp3` 立体声原文件双发）以保留完整左右耳声场。

### 模板 3：QC 试听后仅重跑第 3 段（其余分段 0 费用缓存复用）
```json
{
  "action": "retry",
  "job_id": "multi_stereo_drama_01",
  "retry_segments": [3],
  "segment_patches": {
    "3": {
      "style": "Close-mic breathy whisper, brisk pacing, clean crisp ending.",
      "text": "<whispering> もう一度いくよ…さん、に、いち！おやすみなさい♪"
    }
  },
  "qc_mode": "stage_for_qc"
}
```

### 模板 4：QC 试听通过，放行投递
```json
{
  "action": "approve",
  "job_id": "multi_stereo_drama_01"
}
```

### 模板 5：批量多音色试听（`batch`）
```json
{
  "job_id": "voice_showcase_01",
  "mode": "batch",
  "qc_mode": "synthesize_only",
  "segments": [
    { "idx": 1, "voice": "Leda", "style": "Playful bright anime tone.", "text": "<giggle> 一番目のサンプルだよっ♪" },
    { "idx": 2, "voice": "Achernar", "style": "Close-mic soft whisper.", "text": "<whispering> 二番目のサンプルだよ…♪" }
  ]
}
```

### 模板 6：异步推送通知（`notify`，替代定时轮询）
任务落盘至 `ready_for_qc` / `done` / `failed` 时，守护通过非阻塞后台线程（`runtime/notify_outbox/`）自动推送通知；支持 `coalesce_ms` 批量合并、目标会话 `RUN_STATE_RUNNING` 忙态暂缓重试、幂等去重与 0% 配额/503 熔断保护：
```json
{
  "job_id": "notify_demo_01",
  "mode": "single",
  "qc_mode": "stage_for_qc",
  "voice": "heroine_main",
  "style": "Soft, affectionate Japanese anime tone, gentle breathing.",
  "text": "<breath> テスト通知だよ♪",
  "notify": {
    "conversation_id": "00000000-0000-0000-0000-000000000001",
    "events": ["ready_for_qc", "done", "failed"],
    "coalesce_ms": 800,
    "label": "demo_qc"
  }
}
```
> 简写支持：`"notify": "<conversation-uuid>"` 等价于监听全部三类事件；`"notify": false` 显式关闭默认推送；也可填 `"webhook_url"` 走 HTTP POST。

### 模板 7：360° 轮流贴耳低语 + 对侧气声 SE 茧原生混音（`binaural_360` + `target_mean` + `se_stems` + `se_cocoon`）
自动完成双向响度拉齐（抹平不同音色 `10 dB` 落差）、唇齿尖峰限幅（`tame_clicks`）、等响度 360° 双耳声像（`L`/`ML`/`CL`/`C`/`CR`/`MR`/`R`）、复用 SE 素材带通拉齐、对侧耳茧自动切片编排，并通过 `-filter_complex_script` 落盘执行（彻底规避 Windows 命令行长度限制）：
```json
{
  "job_id": "binaural_360_cocoon_01",
  "mode": "concat",
  "qc_mode": "stage_for_qc",
  "audio": {
    "format": "mp3",
    "sample_rate": 44100,
    "gap_ms": 250,
    "lead_in_ms": 250,
    "tail_pad_ms": 600,
    "pan_profile": "binaural_360",
    "vocal_preset": "whisper_clean",
    "tame_clicks": true,
    "normalize": {
      "mode": "target_mean",
      "target_mean_db": -27.5,
      "max_boost_db": 6.0,
      "max_cut_db": 8.0
    },
    "se_stems": {
      "breath_a": { "path": "./se_breath_a.wav", "max_sec": 42, "highpass_hz": 120, "lowpass_hz": 7200, "tame_limit": 0.18, "target_mean_db": -41.0, "role": "breath" },
      "wet": { "file": "freesound/mouth_wet_1.mp3", "highpass_hz": 180, "lowpass_hz": 2800, "target_mean_db": -42.5, "role": "wet" }
    },
    "se_cocoon": {
      "mode": "auto_opposite",
      "breath_stems": ["breath_a"],
      "wet_stem": "wet",
      "layers_per_turn": 2,
      "include_wet_on": ["L", "ML", "MR"],
      "breath_gain_db": -1.0,
      "wet_gain_db": -1.5
    }
  },
  "segments": [
    { "idx": 1, "role": "center_lead", "voice": "heroine_main", "pan": "C", "style": "Ultra-soft close-mic whisper.", "text": "<whispering> 真ん中から優しく囁くよ…" },
    { "idx": 2, "role": "left_ear", "voice": "heroine_whisper", "pan": "L", "style": "Close-mic breathy ASMR whisper.", "text": "<whispering> 左の耳元だよ…" },
    { "idx": 3, "role": "right_ear", "voice": "Despina", "pan": "R", "style": "Warm languid close-mic whisper.", "text": "<whispering> 右からも聞いててね…" }
  ]
}
```
> 若需精细手动编排，可在任意分段上写 `"se_layers": [{"stem": "breath_a", "pan": "R", "trim_start": 0.5, "duration": 14.0, "offset_sec": 1.0, "gain_db": -1.0}]` 覆盖该段的自动对侧铺底。`se_stems` 也支持内联 `"tts": {"voice": "...", "style": "...", "text": "..."}` 按需现合并走 SHA-256 缓存。
