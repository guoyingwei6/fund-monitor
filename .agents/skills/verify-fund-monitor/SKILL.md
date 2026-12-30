---
name: verify-fund-monitor
description: 在离线隔离环境下验证 fund-monitor 核心脚本编译、全量单元测试、策略口径及公开看板数据结构。
---

# Fund Monitor 隔离验收 Runbook

## Launch & Isolate

- **硬安全红线**：清空凭据不能替代网络 Mock，验收必须依赖离线单测 Mock；严禁触发真实 Bark 推送、严禁向正式 Notion 持仓/交易流水数据库写入测试数据、严禁在文档/日志/测试中硬编码 Notion DB ID、Token 或 Bark 地址。
- 若使用 `.agents/environment.json` 初始化的环境，先执行 `. "$HOME/.venvs/fund-monitor/bin/activate"`（容器若缺 `venv`/`ensurepip` 则直接报环境缺失并停止）。
- 在同一 shell 中完成隔离（`fund_intraday_alert.py` 读取 `NOTION_TOKEN`/`NOTION_DATABASE_ID`/`NOTION_TRADES_DATABASE_ID`/`BARK_URL`，未读 `BARK_KEY`）：
  ```bash
  set -eu
  STATE=$(mktemp -d)
  unset NOTION_TOKEN NOTION_DATABASE_ID NOTION_TRADES_DATABASE_ID BARK_URL
  export PYTHONDONTWRITEBYTECODE=1 PYTHONPYCACHEPREFIX="$STATE/pycache"
  cleanup() {
    if [ -f "$STATE/http.pid" ]; then
      PID=$(cat "$STATE/http.pid")
      kill "$PID" 2>/dev/null || true
      wait "$PID" 2>/dev/null || true
    fi
    rm -rf "$STATE"
  }
  trap cleanup EXIT
  ```

## Doctor

在已隔离 shell 中检查 Python 3、核心轻量依赖导入与根目录 5 个核心脚本编译（字节码写入 `$STATE/pycache`，不污染仓库）：
```bash
python3 --version
python3 -c "import requests, jsonschema; print('CORE_DEPS_OK')"
python3 -m py_compile fund_intraday_alert.py fund_monitor.py fund_lookup.py record_trade_from_ocr.py record_trade_from_image.py
```
`akshare` 未纳入默认云端冷启动（全量 74 项离线单测、`fund_intraday_alert.py`、`fund_lookup.py` 及记账脚本均不顶层依赖它），仅在修改或测试 `fund_monitor.py` 盘后 `akshare` 市场温度接口时按需执行 `pip install 'akshare>=1.12.0'`。

## Drive

1. 运行全量离线单元测试（`tests/` 下 4 个测试文件，当前基线 74 项用例）：
   ```bash
   python3 -m unittest discover -s tests -v
   ```
2. 确认关键策略与估值口径均由 Mock 单测覆盖（不得改为联网实盘调用）：
   - ETF 联接 `×95%` / 美股 `.NDX ×95%`（`TARGET_ETF_MAP`、`fetch_target_etf_quotes`、`fetch_realtime_quotes`、`is_us_qdii_fund`）：`test_fetch_target_etf_quotes_domestic_and_ndx`、`test_fetch_realtime_quotes_target_etf_priority_over_sina`、`test_is_us_qdii_fund_excludes_ashare_sp_dividend`。
   - `14:35` 截单决策与双层防重（`is_decision_window`、`build_intraday_decision_summary`、`has_today_notion_decision`）：`test_is_decision_window_boundaries_and_force`、`test_main_decision_summary_once_per_day_dual_guard`、`test_dual_track_buy_rebalance_and_tactical_drop`。
   - `20:80` 合并桶再平衡与定投暂停（`calculate_rebalancing`、`dca_suggestion`）：`test_calculate_rebalancing_shared_bucket_frozen_and_active`、`test_calculate_rebalancing_shared_bucket_on_target`、`test_tiered_stop_profit_and_overweight_dca_pause`。
3. 启动看板静态服务，轮询就绪并执行公开字段白名单与正则扫描（有限规则扫描不等价于绝对零隐私泄露）：
   ```bash
   python3 -m http.server 18085 --bind 127.0.0.1 --directory fund-alert-pages >"$STATE/http.log" 2>&1 &
   SERVER_PID=$!
   echo "$SERVER_PID" >"$STATE/http.pid"
   READY=0
   for _ in $(seq 1 30); do
     kill -0 "$SERVER_PID" 2>/dev/null || { cat "$STATE/http.log" >&2; exit 1; }
     CODE=$(curl -sS --max-time 2 -o /dev/null -w "%{http_code}" http://127.0.0.1:18085/ || true)
     [ "$CODE" = "200" ] && READY=1 && break
     sleep 0.1
   done
   [ "$READY" = "1" ] || { echo "server timeout" >&2; cat "$STATE/http.log" >&2; exit 1; }
   for path in / /data/funds.json /data/quotes.json; do
     CODE=$(curl -sS --max-time 10 -o /dev/null -w "%{http_code}" "http://127.0.0.1:18085${path}")
     [ "$CODE" = "200" ] || { echo "unexpected $path HTTP $CODE" >&2; exit 1; }
     echo "$path=$CODE"
   done
   python3 -c 'import json, pathlib, re
base = pathlib.Path("fund-alert-pages/data")
f_top, f_item = {"updated_at","source","funds"}, {"code","name","layer","upPct","downPct","enabled","source"}
q_top, q_item = {"updated_at","source","quotes"}, {"code","name","est_nav","est_rate","gztime","nav","nav_date","quote_source","underlying","is_domestic_live"}
ban = re.compile(r"(\b[0-9a-f]{32}\b|\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b|" + "ntn" + r"_[A-Za-z0-9]{10,}|" + "secret" + r"_[A-Za-z0-9]{10,}|" + "day" + r"\.app)", re.I)
files = sorted(base.rglob("*.json"))
if not files: raise ValueError("no json files under data/")
for p in files:
    raw = p.read_text("utf-8")
    if ban.search(raw): raise ValueError(f"pattern hit: {p}")
    json.loads(raw)
fd = json.loads((base / "funds.json").read_text("utf-8"))
if not isinstance(fd, dict) or set(fd) - f_top or not isinstance(fd.get("funds"), list): raise ValueError("invalid funds.json schema")
for item in fd["funds"]:
    if not isinstance(item, dict) or set(item) - f_item: raise ValueError(f"unexpected fund item: {item}")
qd = json.loads((base / "quotes.json").read_text("utf-8"))
if not isinstance(qd, dict) or set(qd) - q_top or not isinstance(qd.get("quotes"), dict): raise ValueError("invalid quotes.json schema")
for val in qd["quotes"].values():
    if not isinstance(val, dict) or set(val) - q_item: raise ValueError("unexpected quote item")
print("PUBLIC_SCHEMA_SCAN_OK", len(fd["funds"]), len(files))'
   ```

## Teardown

1. 与启动/探针同 shell 执行时，`trap cleanup EXIT` 会自动按 `$STATE/http.pid` 终止进程并删除 `$STATE`（含 `$STATE/pycache`）。若分步执行，仅执行 `cleanup` 后确认 `$STATE` 已移除。
2. 严禁删除 `.alert_state.json`（可能存有真实防重状态）；严禁使用 `pkill -f "http.server 18085"`。最后运行 `git status --short` 确认工作区无测试产物或业务代码改动。
