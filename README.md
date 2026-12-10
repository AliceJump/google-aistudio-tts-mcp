# Google AI Studio TTS MCP (`google-aistudio-tts-mcp`)

> **工具参数与调用模板速查请看 -> [TTS_QUICKSTART.md](TTS_QUICKSTART.md)**（多 Key 档案与热切换、10 个 MCP 工具精确参数名/返回值结构、长音频分段拼接与音色定制/克隆模板）。  
> **声明式 JSON 后台异步队列手册请看 -> [TTS_QUEUE_SCHEMA.md](TTS_QUEUE_SCHEMA.md)**（`tts_queue_daemon.py` + `tts_ctl.py`，支持分段 SHA-256 缓存、立体声定位、BGM/Foley 混音与质检暂存）。

基于官方 `google-genai` SDK（强制 `v1beta` 端点）的本地 `stdio` MCP 服务，面向 Google AI Studio **Gemini 3.8 / 2.5 TTS** 语音合成、双人对话播客、Prompt 音色设计（Voice Design / Remixing）、参考音频克隆（Voice Replication）及声明式 JSON 后台异步批处理队列。

## 1. 安装与配置（热生效，无需重启）

```powershell
uv venv .venv
uv pip install --python .venv/Scripts/python.exe -r requirements.txt
Copy-Item config.example.json config.json
```

编辑项目目录下的 `config.json`（也可通过环境变量 `AISTUDIO_TTS_CONFIG` 指定配置文件路径；兼容旧版顶层 `"api_key"`，推荐使用多 Key `"api_keys"` 结构）：

```json
{
  "active_key": "key1",
  "auto_failover_on_429": true,
  "api_keys": {
    "key1": {
      "api_key": "<YOUR_GEMINI_API_KEY_1>",
      "label": "Primary Profile",
      "budget_usd": 10.0,
      "initial_spent_usd": 0.0,
      "warn_ratio": 0.80
    },
    "key2": {
      "api_key": "<YOUR_GEMINI_API_KEY_2>",
      "label": "Backup Profile",
      "budget_usd": 40.0,
      "initial_spent_usd": 0.0,
      "warn_ratio": 0.80
    }
  },
  "default_model": "gemini-3.8-flash-tts",
  "default_voice": "Leda",
  "proxy_url": "",
  "output_dir": "./outputs",
  "queue_daemon": {
    "queue_dir": "./tts_queue",
    "output_dir": "./outputs",
    "default_voice": "Leda",
    "default_key_name": "key1",
    "voice_aliases": {},
    "custom_voice_failover_pairs": [],
    "kanji_safe_fixes": {}
  }
}
```

- **动态热读取**：每次调用都会实时读取 `config.json`，修改 `api_key`、`active_key`、`proxy_url` 或预算额度后**无需重启 MCP 客户端**。如需走本地 HTTP 代理，在 `"proxy_url"` 中填入代理地址（如 `"http://127.0.0.1:7890"`）或设置 `AISTUDIO_TTS_PROXY` / `HTTPS_PROXY` 环境变量；留空则直连。
- **预算水位提醒与硬拦截**：
  - 单次调用可在参数中显式传 `key_name: "key2"` 临时选用指定 Key，也可调用 `tts_switch_key` 持久切换默认活跃 Key。
  - 累计花费达 `warn_ratio`（默认 `80%`）自动附带 `budget_warning`；达 `100%` 默认拒绝调用（防止超支），除非单次显式传 `ignore_budget: true`。
  - 本地用量账本默认写于 `./usage_log.jsonl`（可通过 `AISTUDIO_TTS_USAGE_LOG` 覆盖，**绝不存任何明文 Key**，仅记录档案名与 8 位 SHA-256 指纹）。

## 2. 暴露的 10 个 MCP 工具

- `tts_status`：查看全部 Key 档案状态、预算余额、当前活跃 Key、输出目录、代理及 SDK 版本（零配额消耗）
- `tts_usage`：按 `all` / `month` / `today` 与可选 `key_name` 查询调用次数、字符数、音频秒数、精确输入/输出 Token、美元费用明细与剩余额度（零配额消耗）
- `tts_switch_key`：持久热切换 `config.json` 中的默认 `active_key`（自动拒绝未填写或占位符 Key）
- `tts_list_models`：查询当前可用 TTS 模型列表
- `tts_list_voices`：列出 30 种官方预置音色；传 `include_library=true` 可检索 Extended Voice Library 及当前 Key 名下的自定义音色
- `tts_create_voice`：调用 Voice Design / Voice Remixing（`POST /v1beta/voices`, `type="prompted"`, `store=true`）创建专属持久化 `voice_...` 音色，并自动保存预览 `sample_audio` WAV
- `tts_clone_voice`：调用官方 Voice Replication（`POST /v1beta/voices`, `type="replicated"`）基于参考音频 `source_audio_path` + 授权录音 `consent_audio_path` 克隆专属音色（支持持久化 `voice_...` 与 7 天无状态 `voicekey_...`）
- `tts_delete_voice`：按 `voice_...` ID 删除已保存的自定义音色
- `tts_generate_speech`：单人语音合成（默认 `gemini-3.8-flash-tts` + `Leda`），支持 `omit_voice=true`、自然语言 `style` 导演提示、自定义 `voice_...` / `voicekey_...`、`ffmpeg rubberband` 无损变调 `pitch_shift`（`0.5~2.0`）、`key_name` 选 Key 与精确计费落盘
- `tts_generate_dialogue`：多角色对话/播客合成（`gemini-3.8-flash-tts` 最多 2 名预置音色说话人），支持逐句 `[director's notes]` 语气标注、`pitch_shift`、`key_name` 与精确计费落盘

## 3. 声明式 JSON 后台异步队列（可选）

对于多角色分段长音频、双耳立体声声像定位、BGM/Foley 侧链闪避混音或带质检（`stage_for_qc`）的批量任务，可运行常驻队列守护 `tts_queue_daemon.py` 并通过 `tts_ctl.py` 控制：

```powershell
# 启动/查看后台轮询守护
.venv\Scripts\python.exe tts_ctl.py start
.venv\Scripts\python.exe tts_ctl.py status --with-api-status

# 离线校验并投递 JSON 任务单
.venv\Scripts\python.exe tts_ctl.py validate ./job_demo.json
.venv\Scripts\python.exe tts_ctl.py submit ./job_demo.json --wait 30
```

详细任务 Schema 与多场景模板见 [TTS_QUEUE_SCHEMA.md](TTS_QUEUE_SCHEMA.md)。

## 4. MCP 客户端挂载示例

在你的 MCP 客户端配置文件（如 `mcp_config.json`）中添加：

```json
{
  "mcpServers": {
    "google-aistudio-tts-mcp": {
      "command": "/path/to/google-aistudio-tts-mcp/.venv/Scripts/python.exe",
      "args": ["/path/to/google-aistudio-tts-mcp/server.py"]
    }
  }
}
```

## 5. 验证命令

```powershell
# 单元测试 + 语法校验（零配额消耗，完全隔离不污染生产配置与账本）
.venv\Scripts\python.exe -m py_compile server.py tts_queue_daemon.py tts_ctl.py
.venv\Scripts\python.exe -m unittest -v test_server.py test_tts_queue_daemon.py

# MCP stdio 协议握手冒烟（追加 --live 可实测真实合成）
.venv\Scripts\python.exe test_smoke.py
```

## 6. 开源许可

MIT License
