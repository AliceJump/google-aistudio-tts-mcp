# Google AI Studio TTS MCP 速查手册（TTS_QUICKSTART）

> **一句话定位**：面向 MCP 客户端与自动化调用方的快速参考手册——覆盖多 Key 档案与容灾切换、10 个 MCP 工具的精确参数名与返回值字段、长音频分段 `ffmpeg concat` 无损拼接命令及定制/克隆音色模板。  
> 服务源码：`./server.py`（`v1.3.0`，`google-genai 3.7.0`，共 10 个 MCP 工具）  
> 配置文件：`./config.json`（热读取，改 Key / 预算 / `active_key` 下次调用即刻生效，**零重启**）  
> 本地账本：`./usage_log.jsonl`（绝不存明文 Key，仅记档案名与 8 位 SHA-256 指纹）

---

## 一、多 Key 档案与切换速查

| 档案名（`key_name`） | 示例标签（`label`） | 示例预算 `budget_usd`（可自定义） | 适用场景 |
| :--- | :--- | :---: | :--- |
| **`key1`** | `Primary Profile` | `$10.00` | 默认活跃 Key（`active_key`），日常单句与定制音色合成 |
| **`key2`** | `Backup Profile` | `$40.00` | 批量长音频任务或 `429` 自动容灾备用 Key |

### 三种选 Key 与容灾机制
1. **单次临时指定（推荐，不改 `config.json`）**：在业务工具参数里传 `"key_name": "key2"`（支持 `tts_generate_speech`、`tts_generate_dialogue`、`tts_create_voice`、`tts_clone_voice`、`tts_delete_voice`、`tts_list_models`、`tts_list_voices`）。
2. **持久热切换默认 Key**：调用 `tts_switch_key` 传入 `{"key_name": "key2"}`，原子写回 `config.json` 的 `"active_key"`，下次调用立即生效。
3. **429 自动容灾**：未显式传 `key_name` 且 `config.json` 中 `"auto_failover_on_429": true` 时，遇 `429 RESOURCE_EXHAUSTED` 自动切往下一个已配置且未超预算的 Key，并在返回值 `usage.failover_from` 标出原 Key。

---

## 二、音色体系与选型速查

### 1. 自定义音色（`voice_...` / `voicekey_...`）使用原则
- 通过 `tts_create_voice`（Prompt 音色设计 / 基于现有音色 Remix）或 `tts_clone_voice`（参考音频 + 授权音频克隆）创建的持久化音色会返回 `voice_<12位ID>`。
- 调用 `tts_list_voices` 并传 `{"include_library": true, "voice_type": ["prompted", "replicated"]}` 可随时列出当前活跃 Key 名下已保存的全部定制音色与到期时间。
- **跨项目隔离**：自定义 `voice_...` 绑定在创建它的 Google AI Studio 项目 / API Key 下，切换 `key_name` 时请传入对应 Key 名下的 `voice_...` ID。

### 2. 通用预置音色速选（多人对话 `tts_generate_dialogue` 仅限预置音色）
- 轻快/明亮：`Leda`（默认，Youthful）、`Zephyr`（Bright）、`Aoede`（Breezy）、`Laomedeia`（Upbeat）
- 温柔/低语：`Achernar`（Soft）、`Vindemiatrix`（Gentle）、`Enceladus`（Breathy）、`Sulafat`（Warm）
- 沉稳/播报：`Kore`（Firm）、`Charon`（Informative）、`Puck`（Upbeat）

---

## 三、10 个 MCP 工具精确参数名 & 返回值顶层字段速查

| 工具名 | 必填参数 | 常用可选参数 | 返回值顶层核心字段名 |
| :--- | :--- | :--- | :--- |
| **`tts_status`** | *(无)* | *(无)* | `api_key_configured`, `api_key_preview`, `active_key`, `auto_failover_on_429`, `config_path`, `usage_log_path`, `default_model`, `default_voice`, `proxy_url`, `output_dir`, `google_genai_version`, **`keys[]`**, **`budget_totals`** |
| **`tts_usage`** | *(无)* | `key_name`, `period` (`"all"`\|`"month"`\|`"today"`), `recent_limit` (`0~100`, 默认 `10`) | `period`, `active_key`, `usage_log_path`, **`per_key`** (按档案名索引的 dict), **`totals`**, **`historical_wav_archive`**, **`recent_calls[]`** |
| **`tts_switch_key`** | `key_name` | *(无)* | `switched`, `previous_key`, `active_key`, **`profile`**, `note` |
| **`tts_generate_speech`** | `text` | `voice`, `omit_voice`, `style`, `model`, `language_code`, `text_normalization` *(3.8 勿传!)*, `pitch_shift` (`0.5~2.0`, 默认 `1.0`), `output_path`, `key_name`, `ignore_budget` | `output_path`, `bytes`, `duration_seconds`, `sample_rate_hz`, `channels`, `source_mime_type`, `model`, `voice`, `voice_omitted`, `pitch_shift`/`pitch_shifted` *(仅非 1.0 时)*, **`usage`**, **`budget_warning`** *(达 80% 时)* |
| **`tts_generate_dialogue`** | `speakers[]`, `turns[]` | `model`, `language_code`, `text_normalization` *(3.8 勿传!)*, `pitch_shift`, `output_path`, `key_name`, `ignore_budget` | `output_path`, `bytes`, `duration_seconds`, `sample_rate_hz`, `channels`, `model`, `speaker_count`, `turn_count`, **`usage`**, **`budget_warning`** *(达 80% 时)* |
| **`tts_create_voice`** | `prompt` | `base_voice`, `display_name`, `description`, `language_code`, `region_code`, `gender`, `pitch` (`low`\|`medium`\|`high`), `accent`, `persona`, `context`, `model`, `store` (默认 `true`), `save_sample` (默认 `true`), `sample_output_path`, `key_name` | **`id`** (`voice_...`), `display_name`, `type`, `language_code`, `model`, `expire_time`, `prompted`, `has_sample_audio`, **`sample_audio_file`**, **`usage`**, `budget_warning` |
| **`tts_clone_voice`** | `source_audio_path`, `consent_audio_path` | `source_mime_type`, `consent_mime_type`, `display_name`, `description`, `language_code`, `region_code`, `gender`, `pitch`, `accent`, `persona`, `context`, `model`, `store` (默认 `true` 返 `voice_...`；`false` 返 7 天无状态 `voicekey_...`), `save_sample`, `sample_output_path`, `key_name`, `ignore_budget` | **`id`** (`voice_...`) 或 **`key`** (`voicekey_...`), `type` (`"replicated"`), `store`, `display_name`, `expire_time`, `has_sample_audio`, **`sample_audio_file`**, **`usage`**, `budget_warning` |
| **`tts_delete_voice`** | `voice_id` | `key_name` | `deleted`, `voice_id` |
| **`tts_list_voices`** | *(无)* | `include_library` (默认 `false`), `search`, `language_code`, `gender`, `pitch`, `persona`, `accent`, `contexts`, `region_code`, `voice_type` (`prebuilt`\|`prompted`\|`replicated`), `page_token`, `limit` (默认 `50`), `key_name` | `prebuilt_count`, `prebuilt_voices[]`, `library_count`, `library_voices[]`, `next_page_token`, `library_error` |
| **`tts_list_models`** | *(无)* | `all_models` (默认 `false`), `key_name` | `count`, `models[]` (`{name, display_name}`) |

### 关键嵌套字段速查（防猜错键名）
- **`tts_status.keys[i]`**：`name`, `label`, `configured`, `active`, `preview`, `budget_usd`, `initial_spent_usd`, `tracked_spent_usd`, `total_spent_usd`, `remaining_usd`, `usage_percent`, `budget_status` (`ok`|`warning`|`exhausted`|`unconfigured`|`unlimited`), `month_cost_usd`, `budget_warning` *(可选)*
- **`tts_status.budget_totals`**：`total_budget_usd`, `total_spent_usd`, `total_remaining_usd`, `configured_budget_usd`, `configured_remaining_usd`, `this_month_tracked_usd`
- **`tts_usage.per_key["key1"]`**：包含上面全部预算字段 + `fingerprint`, `warn_ratio`, `period_calls`, `period_chars`, `period_duration_seconds`, `period_prompt_tokens`, `period_audio_tokens`, `period_total_tokens`, `period_cost_usd`, `by_model`
- **`tts_usage.totals`**：`period_calls`, `period_chars`, `period_duration_seconds`, `period_prompt_tokens`, `period_audio_tokens`, `period_total_tokens`, `period_cost_usd`, `initial_spent_usd`, `tracked_spent_usd`, `total_spent_usd`, `total_budget_usd`, `total_remaining_usd`, `configured_budget_usd`, `configured_remaining_usd`
- **`tts_generate_speech.usage`**：`key_name`, `key_label`, `model`, `input_chars`, `duration_seconds`, `prompt_tokens`, `output_audio_tokens`, `total_tokens`, `estimated`, `cost_usd`, `key_total_spent_usd`, `key_budget_usd`, `key_remaining_usd`, `key_usage_percent`, `budget_status`, `failover_from` *(仅 429 容灾时)*, `budget_warning` *(达 80% 时)*

---

## 四、常用调用模板

### 模板 A：单句日语语音（`tts_generate_speech`）

**1) 用 `key1` 自定义持久化音色（默认活跃 Key，可省略 `key_name`）：**
```json
{
  "text": "<giggle> おかえりなさい！今日も一日いっぱい頑張ったね♪",
  "voice": "voice_example12345",
  "language_code": "ja-JP",
  "style": "Playful, cheerful, warm Japanese anime tone, light airy breath, lively cadence.",
  "output_path": "./outputs/reply_01.wav"
}
```

**2) 显式指定 `key2` 备用档案调用其名下的自定义持久化音色：**
```json
{
  "key_name": "key2",
  "text": "<whispering> ねぇ…まだ起きてるの？<breath> ゆっくり休んでね。",
  "voice": "voice_example67890",
  "language_code": "ja-JP",
  "style": "Soft, gentle breathy anime whisper, slow soothing pacing.",
  "output_path": "./outputs/reply_key2_01.wav"
}
```

**3) 近讲轻语 / ASMR 风格合成：**
```json
{
  "key_name": "key1",
  "text": "<whispering> おやすみ…<breath> 今日はもう何もしなくていいからね。",
  "voice": "voice_example12345",
  "language_code": "ja-JP",
  "style": "Close-mic ASMR whisper, velvety soft, slow tender breathing.",
  "output_path": "./outputs/asmr_01.wav"
}
```

> **防踩坑提示**：
> - `gemini-3.8-flash-tts`（默认模型）上**切勿传 `text_normalization`**，Google API 当前传该字段会直接返回 400。
> - `3.8` 支持行内声学标签：`<whispering>`、`<breath>`、`<giggle>`、`<sigh>`、`...` 停顿；`style` 推荐用纯英文声学描述词，避免写具体年龄/元规则。
> - 若自定义音色创建时本身已偏高音（`high` pitch），`pitch_shift` 保持默认 `1.0` 即可，避免叠音过尖；使用 `Leda` 等预置音色时可按需尝试 `pitch_shift: 1.10`。

---

### 模板 B：长音频分段（每段 `<= 10~13s`）+ `ffmpeg concat` 无损拼接

超过 15 秒的单段容易出现语气漂移或节奏崩坏，**最佳实践**：按意群拆成 `4~6` 段（每段约 30~55 个日文字符，实测 `8~13s`），依次调用 `tts_generate_speech` 输出到 `seg_01.wav`..`seg_06.wav`，再插入 `0.25s` 静音无损拼接为单声道 `24000 Hz pcm_s16le` WAV：

```powershell
# 1. 工作目录（确保所有分段都是 24000Hz mono pcm_s16le）
$dir = "./outputs/long_job"

# 2. 生成 0.25 秒同格式静音垫片（24000Hz / mono / pcm_s16le）
ffmpeg -y -v error -f lavfi -i anullsrc=r=24000:cl=mono -t 0.25 -c:a pcm_s16le "$dir/sil_250ms.wav"

# 3. 写入 concat 清单（注意单引号 + 正斜杠，UTF-8 无 BOM）
@(
  "file '$dir/seg_01.wav'"
  "file '$dir/sil_250ms.wav'"
  "file '$dir/seg_02.wav'"
  "file '$dir/sil_250ms.wav'"
  "file '$dir/seg_03.wav'"
) | Set-Content -Path "$dir/concat_list.txt" -Encoding utf8NoBOM

# 4. 无损拼接输出最终 WAV（统一重采样参数确保万无一失）
ffmpeg -y -v error -f concat -safe 0 -i "$dir/concat_list.txt" -ar 24000 -ac 1 -c:a pcm_s16le "$dir/final_merged.wav"

# 5. 质检时长与采样率
ffprobe -v error -show_entries format=duration -show_entries stream=sample_rate,channels,codec_name -of default=noprint_wrappers=1 "$dir/final_merged.wav"
```

---

### 模板 C：创建定制音色（`tts_create_voice`）

**示例：在 `key2` 上创建轻语风格定制音色 `Custom_JP_ASMR_Whisper_v1`：**
```json
{
  "key_name": "key2",
  "display_name": "Custom_JP_ASMR_Whisper_v1",
  "language_code": "ja-JP",
  "gender": "female",
  "pitch": "medium",
  "prompt": "A close-mic ASMR whispering female voice, velvety and soft, rich breathy airiness, gentle warmth, delicate sighs, smooth Japanese anime cadence with native Tokyo Japanese pronunciation.",
  "store": true,
  "save_sample": true
}
```

**返回结构示例（核心字段）：**
```json
{
  "id": "voice_example12345",
  "display_name": "Custom_JP_ASMR_Whisper_v1",
  "type": "prompted",
  "language_code": "ja-JP",
  "model": "models/gemini-3.8-flash-tts",
  "expire_time": "2027-12-07T06:51:52.404643+00:00",
  "has_sample_audio": true,
  "sample_audio_file": {
    "output_path": "./outputs/voice_sample_voice_example12345.wav",
    "bytes": 790000,
    "duration_seconds": 16.44,
    "sample_rate_hz": 24000,
    "channels": 1
  },
  "usage": {
    "key_name": "key2",
    "cost_usd": 0.003774,
    "estimated": true,
    "key_total_spent_usd": 0.003774,
    "key_budget_usd": 40.0,
    "key_remaining_usd": 39.996226
  }
}
```
> **安全词提示**：`prompt` 仅使用纯声学音色词（`high-pitched`, `delicate`, `airy`, `sweet`, `anime character`, `narrow vocal tract`），**不要写具体未成年岁数或 child/kid 等字眼**，否则会被 Google Voice Design 安全过滤器拦截。

---

### 模板 D：查状态 / 查消费账本 / 切默认 Key

**1) `tts_status`（零配额，查全部 Key 余额与活跃状态）：**
- 入参：`{}`
- 返回核心结构：
```json
{
  "api_key_configured": true,
  "active_key": "key1",
  "auto_failover_on_429": true,
  "default_model": "gemini-3.8-flash-tts",
  "default_voice": "Leda",
  "proxy_url": "",
  "keys": [
    {
      "name": "key1",
      "label": "Primary Profile",
      "configured": true,
      "active": true,
      "budget_usd": 10.0,
      "initial_spent_usd": 0.5,
      "tracked_spent_usd": 0.0,
      "total_spent_usd": 0.5,
      "remaining_usd": 9.5,
      "usage_percent": 5.0,
      "budget_status": "ok",
      "month_cost_usd": 0.0
    },
    {
      "name": "key2",
      "label": "Backup Profile",
      "configured": true,
      "active": false,
      "budget_usd": 40.0,
      "initial_spent_usd": 0.0,
      "tracked_spent_usd": 0.006334,
      "total_spent_usd": 0.006334,
      "remaining_usd": 39.993666,
      "usage_percent": 0.02,
      "budget_status": "ok",
      "month_cost_usd": 0.006334
    }
  ],
  "budget_totals": {
    "total_budget_usd": 50.0,
    "total_spent_usd": 0.506334,
    "total_remaining_usd": 49.493666,
    "configured_budget_usd": 50.0,
    "configured_remaining_usd": 49.493666,
    "this_month_tracked_usd": 0.006334
  }
}
```

**2) `tts_usage`（零配额，查某 Key / 本日 / 本月 / 全量精确账单）：**
- 入参示例：`{"period": "month", "key_name": "key2", "recent_limit": 5}`（全参数均可选）
- 返回核心结构：`period`、`active_key`、`per_key["key2"]`（含 `period_calls`/`period_chars`/`period_duration_seconds`/`period_prompt_tokens`/`period_audio_tokens`/`period_cost_usd`/`by_model` + 生命周期预算字段）、`totals`、`historical_wav_archive`（可选历史 WAV 基线统计，`included_in_initial_baseline: true` 时不重复计入总额）、`recent_calls[]`。

**3) `tts_switch_key`（零配额，热切换 `active_key`）：**
- 入参：`{"key_name": "key2"}`
- 返回：`{"switched": true, "previous_key": "key1", "active_key": "key2", "profile": { ... }, "note": "..."}`

---

### 模板 E：后台异步队列任务单（`tts_queue_daemon.py`）

需要自动处理分段缓存、响度均衡、立体声定位或 BGM 混音时，可将 JSON 任务单写入 `queue_dir/pending/<job_id>.json`（完整字段见 [TTS_QUEUE_SCHEMA.md](TTS_QUEUE_SCHEMA.md)）：

```json
{
  "job_id": "demo_concat_01",
  "mode": "concat",
  "qc_mode": "synthesize_only",
  "audio": {
    "gap_ms": 200,
    "normalize": "safe_asmr",
    "format": "wav"
  },
  "segments": [
    {
      "idx": 1,
      "voice": "Leda",
      "style": "Warm, cheerful conversational Japanese tone.",
      "text": "<giggle> こんにちは！最初のパートだよ♪"
    },
    {
      "idx": 2,
      "voice": "Achernar",
      "style": "Gentle, calm storytelling cadence.",
      "text": "そしてこちらが二つ目のパートです。"
    }
  ]
}
```

---

### 模板 F：声音克隆 / 复刻（`tts_clone_voice`，官方 Voice Replication）

Google AI Studio API 原生支持 `POST /v1beta/voices`（`type="replicated"`），但服务端**强制校验同说话人的真实授权录音**（`consent_audio_path` 必须由该说话人一字不差朗读对应语言的官方授权声明，否则服务端返回 `400 FINISH_REASON_INPUT_VR_TAKEDOWN`）：

- **英语（`en-US`）**：`I am the owner of this voice and I consent to Google using this voice to create a synthetic voice model.`
- **日语（`ja-JP`）**：`私はこの音声の所有者であり、Googleがこの音声を使用して音声合成モデルを作成することを承認します。`
- **中文（`zh-CN`）**：`我是此声音的拥有者并授权谷歌使用此声音创建语音合成模型。`

```json
{
  "key_name": "key2",
  "source_audio_path": "./samples/speaker_sample_15s.wav",
  "consent_audio_path": "./samples/speaker_consent.wav",
  "display_name": "My_Cloned_Voice_v1",
  "language_code": "ja-JP",
  "store": true,
  "save_sample": true
}
```
> **重要边界**：AI 合成的 `prompted` 音色（如 `key1` 的 `voice_example12345`）无真人声源录制授权声明且带有 SynthID 水印，不能通过合成伪造授权录音绕过 Google 授权校验；跨 Key 迁移合成音色请使用 `tts_create_voice`（多候选试听挑选 + `base_voice` Remix / `pitch_shift` 微调）。

---

## 五、计价参考、预算守卫与排错速查

| 模型 | 2026-12-31 前输入 / 音频输出（每 1M tokens） | 2027-01-01 起 | 约合每分钟音频（25 tok/s） |
| :--- | :---: | :---: | :---: |
| `gemini-3.8-flash-tts`（默认） | `$0.50` / `$9.00` | `$1.00` / `$18.00` | `~$0.0135 / 分钟`（10s ≈ 1.6 分钱） |
| `gemini-3.8-flash-lite-tts` | `$0.50` / `$6.00` | `$1.00` / `$12.00` | `~$0.009 / 分钟` |
| `gemini-2.5-flash-preview-tts` | `$0.50` / `$10.00` | 同左 | `~$0.015 / 分钟` |
| `gemini-2.5-pro-preview-tts` | `$1.00` / `$20.00` | 同左 | `~$0.030 / 分钟` |

- **80% 预警**：返回顶层和 `usage` 中同时出现 `budget_warning` 字段。
- **100% 硬拦截**：在请求 API 前直接抛 `Budget limit reached...`（零配额浪费）；可切 `tts_switch_key`、调高 `config.json` 中 `budget_usd`，或单次传 `"ignore_budget": true` 放行。
- **`400 FAILED_PRECONDITION: User location is not supported`**：当前代理出口节点地区不支持，须切换至受支持地区的代理节点。
- **`NOT_FOUND` / 音色无效报错**：核查是否把 `key1` 的 `voice_example12345` 错传给了 `key2`（或反之）。
