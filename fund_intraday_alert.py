"""
基金盘中异动监控脚本 - 云端自动化定时检测与 Bark 实时推送
运行环境: GitHub Actions (每 15-20 分钟自动调度)
数据源: 东方财富移动端盘中实时估值接口
"""

import os
import json
import re
import time
import urllib.parse
from datetime import datetime, date, timezone, timedelta
import requests

# ── 基础配置与时区 ────────────────────────────────────
CST = timezone(timedelta(hours=8))

NOTION_TOKEN = os.environ.get("NOTION_TOKEN", "").strip()
NOTION_DATABASE_ID = os.environ.get("NOTION_DATABASE_ID", "25bf49a100364b528fcf8c84077c338a").strip()
NOTION_TRADES_DATABASE_ID = os.environ.get("NOTION_TRADES_DATABASE_ID", "b7a9b06a-b7db-43f0-b825-aa8e61af1285").strip()
BARK_URL = os.environ.get("BARK_URL", "").strip()
PAGES_URL = os.environ.get("PAGES_URL", "https://guoyingwei6.github.io/fund-monitor/").strip()

# 涨跌幅触发阈值（百分比），股票层默认 ±1.5%，债券层默认 ±0.5%，美股QDII默认 ±2.0%
STOCK_ALERT_THRESHOLD = float(os.environ.get("STOCK_ALERT_THRESHOLD", "1.5"))
BOND_ALERT_THRESHOLD = float(os.environ.get("BOND_ALERT_THRESHOLD", "0.5"))
QDII_ALERT_THRESHOLD = float(os.environ.get("QDII_ALERT_THRESHOLD", "2.0"))

# 再平衡与分级止盈阈值（小数，如 0.05 = 5%）
REBALANCE_THRESHOLD = float(os.environ.get("REBALANCE_THRESHOLD", "0.05"))
HARD_OVERWEIGHT_THRESHOLD = float(os.environ.get("HARD_OVERWEIGHT_THRESHOLD", "0.08"))

# 方案 A（默认增量建仓优先）：月度买入总预算、周度控速预算，以及主线是否允许止盈赎回
MONTHLY_BUY_BUDGET = float(os.environ.get("MONTHLY_BUY_BUDGET", "2000"))
WEEKLY_BUY_BUDGET = float(os.environ.get("WEEKLY_BUY_BUDGET", str(round(MONTHLY_BUY_BUDGET / 4.0, 2))))
CORE_SELL_ENABLED = os.environ.get("CORE_SELL_ENABLED", "false").lower() in ("1", "true", "yes")

# 强制生成并推送 14:35 截单前决策汇总（忽略时间窗与当日防重）
FORCE_DECISION_SUMMARY = os.environ.get("FORCE_DECISION_SUMMARY", "false").lower() in ("1", "true", "yes")

MARKET_CALLOUT_MARKER = "<!-- MARKET_CALLOUT -->"
INTRADAY_DECISION_START = "<!-- INTRADAY_DECISION -->"
INTRADAY_DECISION_END = "<!-- /INTRADAY_DECISION -->"
DECISION_HEADER_PREFIX = "🎯 午盘截单决策"

DEFAULT_STRATEGY_DESCRIPTION = "\n".join([
    "🎯 长期投资配置方案：",
    "⏳ 目标持有期：30年",
    "📈 预期年化：6-9%，进取目标10%",
    "⚖️ 配置比例：债券20%，股票80%",
    f"🔗 盘中估值看板：{PAGES_URL}",
])

EXCLUDED_BUCKET_ROLES = {"卫星清退", "待清退", "观察"}
SATELLITE_EXIT_ROLES = {"卫星清退", "待清退"}
FIFO_DISCLAIMER = "基于已入库流水测算，赎回前请核对支付宝费率页"

# 支付宝专享 D 类/常见限购 QDII 兜底单日限额（元）；Notion「单日限额」有值时优先使用 Notion
DEFAULT_DAILY_PURCHASE_LIMITS: dict[str, float] = {
    "022525": 100.0,
    "016452": 10.0,
    "160213": 10.0,
}

# 场内目标 ETF / 美股指数映射（联接基金持有约 95% 目标 ETF + 5% 现金）
TARGET_ETF_MAP: dict[str, tuple[str, float, str]] = {
    "022459": ("sz159361", 0.95, "场内目标ETF实时现价×95%(A500ETF易方达)"),
    "008163": ("sh515450", 0.95, "场内目标ETF实时现价×95%(红利低波50ETF南方)"),
    "021457": ("sz159545", 0.95, "场内目标ETF实时现价×95%(港股通红利低波ETF)"),
    "025491": ("sh562420", 0.95, "场内目标ETF实时现价×95%(卫星ETF平安)"),
    "004597": ("sh512700", 0.95, "场内目标ETF实时现价×95%(银行ETF南方)"),
    "002611": ("sh518800", 0.95, "场内目标ETF实时现价×95%(黄金ETF)"),
    "016452": ("s_usNDX", 0.95, "隔夜纳斯达克100收盘实涨跌×95%(.NDX)"),
    "022525": ("s_usNDX", 0.95, "隔夜纳斯达克100收盘实涨跌×95%(.NDX)"),
    "160213": ("s_usNDX", 0.95, "隔夜纳斯达克100收盘实涨跌×95%(.NDX)"),
}


def shorten_fund_name(name: str) -> str:
    """将冗长基金全称精简为适合手机推送单行展示的简称，并保留末尾份额类别。"""
    raw = (name or "").strip()
    if not raw:
        return ""
    s = re.sub(r"[（(]QDII[)）]", "", raw, flags=re.IGNORECASE)
    s = s.replace("人民币", "").strip()

    # 提取末尾份额字母（如 A/C/D/E/I/H）
    cls_match = re.search(r"([A-Za-z])$", s)
    share_cls = cls_match.group(1).upper() if cls_match else ""
    body = s[:-1] if share_cls else s

    replacements = (
        ("交易型开放式指数证券投资基金", ""),
        ("指数型发起式证券投资基金", ""),
        ("证券投资基金", ""),
        ("恒生港股通红利低波动", "港股通红利"),
        ("恒生港股通红利低波", "港股通红利"),
        ("标普红利低波50", "标普红利50"),
        ("纳斯达克100", "纳指100"),
        ("ETF发起式联接", ""),
        ("ETF发起联接", ""),
        ("ETF联接", ""),
        ("发起式联接", ""),
        ("指数发起式", ""),
        ("指数发起", ""),
        ("灵活配置混合", ""),
        ("纯债债券", "纯债"),
    )
    for old, new in replacements:
        body = body.replace(old, new)
    body = re.sub(r"(纳指100)指数", r"\1", body)
    body = body.replace("混合", "")
    body = re.sub(r"\s+", "", body).strip("（）()·-")
    return f"{body}{share_cls}" if body else raw


def parse_daily_limit_from_html(html: str, code: str = "") -> float | None:
    """从天天基金详情页 HTML 提取单日申购限额（元）；无明确限制时回退默认限额。"""
    clean = re.sub(r"<[^>]+>|&nbsp;|\s+", " ", html or "")
    match = re.search(r"交易状态：\s*(.*?)\s*(?:购买手续费|成立日期|基金经理)", clean)
    status_text = match.group(1).strip() if match else clean

    cap_match = re.search(r"单日累计购买上限\s*([\d,]+(?:\.\d+)?)\s*(万)?元", status_text)
    if cap_match:
        val = float(cap_match.group(1).replace(",", ""))
        if cap_match.group(2) == "万":
            val *= 10000.0
        return val

    if "暂停申购" in status_text and code not in DEFAULT_DAILY_PURCHASE_LIMITS:
        return 0.0

    return DEFAULT_DAILY_PURCHASE_LIMITS.get(code)


def fetch_eastmoney_daily_limit(code: str) -> float | None:
    """按需懒加载单只买入候选基金的单日申购限额（元）。"""
    c = (code or "").strip()
    if not c:
        return None
    try:
        resp = requests.get(
            f"https://fund.eastmoney.com/{c}.html",
            headers=EASTMONEY_HEADERS,
            timeout=5,
        )
        resp.raise_for_status()
        resp.encoding = "utf-8"
        return parse_daily_limit_from_html(resp.text, code=c)
    except Exception:
        return DEFAULT_DAILY_PURCHASE_LIMITS.get(c)


def is_us_qdii_fund(name: str, code: str = "") -> bool:
    """判断是否为海外美股/QDII 基金（避免将“南方标普红利低波50”等 A 股红利基金误判为美股 QDII）。"""
    return (
        "QDII" in name
        or "纳斯达克" in name
        or "美股" in name
        or ("标普" in name and "红利" not in name and "A股" not in name)
    )


def _safe_float(val, default: float = 0.0) -> float:
    if val is None or val == "":
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def _parse_iso_date(raw: str | None) -> date | None:
    if not raw:
        return None
    text = str(raw).strip()[:10]
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def _parse_target_ratio_info(prop: dict | None) -> tuple[float, bool]:
    """解析目标占比字段，返回 (比例小数, 是否配置了有效值)，兼容 rich_text 与 number。"""
    if not prop:
        return 0.0, False
    if prop.get("type") == "number" or "number" in prop:
        val = prop.get("number")
        if val is None:
            return 0.0, False
        try:
            num = float(val)
            return (num / 100.0 if num > 1.0 else num), True
        except (TypeError, ValueError):
            return 0.0, False
    items = prop.get("rich_text", [])
    text = items[0]["plain_text"].strip() if items else ""
    if not text:
        return 0.0, False
    is_pct = text.endswith("%")
    try:
        num = float(text.rstrip("%").strip())
        return (num / 100.0 if (is_pct or num > 1.0) else num), True
    except ValueError:
        return 0.0, False


def _parse_target_ratio(prop: dict) -> float:
    """解析目标占比字段，兼容 rich_text（如 '15%'）和 number（如 0.15 或 15）。"""
    ratio, _ = _parse_target_ratio_info(prop)
    return ratio


# 是否强制检查（用于测试或工作流手动触发，不检查休市）
FORCE_CHECK = os.environ.get("FORCE_CHECK", "false").lower() in ("1", "true", "yes")

STATE_FILE = os.path.join(os.path.dirname(__file__), ".alert_state.json")

EASTMONEY_HEADERS = {
    "Referer": "http://fund.eastmoney.com/",
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
}


# ── 交易时间与交易日判定 ──────────────────────────────

def is_cn_trade_day(target_date: date) -> bool:
    """判断今天是否为 A 股交易日（轻量化检查，无需 akshare）。"""
    if target_date.weekday() >= 5:
        return False
    try:
        resp = requests.get(f"https://timor.tech/api/holiday/info/{target_date.strftime('%Y-%m-%d')}", timeout=3)
        if resp.status_code == 200:
            data = resp.json()
            holiday_type = data.get("type", {}).get("type")
            # 1: 周末, 2: 节假日
            if holiday_type in (1, 2):
                return False
    except Exception:
        pass
    return True


def is_trading_hours(now: datetime) -> tuple[bool, str]:
    """判断当前时间是否处于交易时段。"""
    if now.weekday() >= 5:
        return False, "周末休市"

    minutes = now.hour * 60 + now.minute
    # 早盘 09:25 - 11:35 默认静音（场外基金按 15:00 收盘净值结算，仅午盘提醒）
    if 565 <= minutes <= 695:
        return False, "早盘静音时段(仅午盘12:55后提醒)"
    # 午盘 12:55 - 15:05 (包含午间准备与收盘缓冲)
    if 775 <= minutes <= 905:
        return True, "午盘时段"
    # 收盘复盘兜底窗口 15:06 - 16:30（避免调度轻微延迟漏报当日大波动）
    if 905 < minutes <= 990:
        return True, "收盘复盘兜底时段"

    return False, f"非交易时段 ({now.strftime('%H:%M')})"


def is_decision_window(now: datetime) -> bool:
    """判断当前是否处于 14:35 截单前汇总决策窗口（工作日 14:30-14:55，或 FORCE_DECISION_SUMMARY=true）。"""
    if FORCE_DECISION_SUMMARY:
        return True
    if now.weekday() >= 5:
        return False
    minutes = now.hour * 60 + now.minute
    return (14 * 60 + 30) <= minutes <= (14 * 60 + 55)


# ── Notion 读取 ────────────────────────────────────────

def _notion_headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {NOTION_TOKEN}",
        "Notion-Version": "2022-06-28",
        "Content-Type": "application/json",
    }


def get_notion_funds() -> list[dict]:
    """从 Notion 数据库读取当前需要监控的持仓基金（自动过滤已清仓且无目标占比的卫星基金）。"""
    if not NOTION_TOKEN:
        print("[错误] 未配置 NOTION_TOKEN")
        return []

    url = f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}/query"
    try:
        resp = requests.post(url, headers=_notion_headers(), json={"page_size": 100}, timeout=15)
        resp.raise_for_status()
        data = resp.json()
    except Exception as e:
        print(f"[错误] 查询 Notion 数据库失败: {e}")
        return []

    funds = []
    for page in data.get("results", []):
        props = page.get("properties", {})

        def get_text(key):
            items = props.get(key, {}).get("rich_text", [])
            return "".join(item.get("plain_text", "") for item in items if isinstance(item, dict)).strip()

        def get_title(key):
            items = props.get(key, {}).get("title", [])
            return "".join(item.get("plain_text", "") for item in items if isinstance(item, dict)).strip()

        def get_select(key):
            return (props.get(key, {}).get("select") or {}).get("name", "")

        fund_code = get_text("基金代码")
        fund_name = get_title("基金名称")
        asset_layer = get_select("资产层")
        # 真实 Notion schema 中「功能定位」为 rich_text，保留 select 兜底兼容历史格式/测试 mock
        role = get_text("功能定位") or get_select("功能定位")
        shares_prop = props.get("持有份额")
        shares_val = shares_prop.get("number") if shares_prop else None
        shares = _safe_float(shares_val, 0.0)
        target_ratio, has_target = _parse_target_ratio_info(props.get("目标占比", {}))
        prev_nav = _safe_float((props.get("当前净值") or {}).get("number"), 0.0)
        valuation_signal = get_select("估值信号") or "暂无"
        monthly_dca = _safe_float((props.get("月定投") or {}).get("number"), 0.0)
        daily_limit_raw = (props.get("单日限额") or {}).get("number")
        daily_limit = (
            max(0.0, _safe_float(daily_limit_raw, 0.0))
            if daily_limit_raw is not None
            else None
        )

        if not (fund_code and fund_name):
            continue

        # 跳过已清仓且目标占比为 0 的历史卫星基金（如已卖出的 002611）
        if shares_prop is not None and shares <= 0 and target_ratio <= 0:
            print(f"  [跳过] {fund_name} ({fund_code}): 持有份额为 0 且目标占比为 0%")
            continue

        funds.append({
            "page_id": page.get("id", ""),
            "fund_code": fund_code,
            "fund_name": fund_name,
            "asset_layer": asset_layer,
            "role": role,
            "shares": shares,
            "target_ratio": target_ratio,
            "has_target": has_target,
            "prev_nav": prev_nav,
            "valuation_signal": valuation_signal,
            "monthly_dca": monthly_dca,
            "daily_limit": daily_limit,
        })

    return funds


# ── 实时估值获取（目标 ETF / 纳指 + 东财 + 新浪三层互补） ────────────────

def fetch_eastmoney_quotes(codes: list[str]) -> dict[str, dict]:
    """批量拉取东方财富移动端实时估值。"""
    if not codes:
        return {}

    url = "https://fundmobapi.eastmoney.com/FundMNewApi/FundMNFInfo"
    params = {
        "Fcodes": ",".join(codes),
        "pageIndex": "1",
        "pageSize": str(len(codes)),
        "Sort": "",
        "SortColumn": "",
        "IsShowSE": "false",
        "P": "F",
        "deviceid": "gh-actions-alert",
        "plat": "Iphone",
        "product": "EFund",
        "version": "6.2.8",
    }
    try:
        resp = requests.get(url, params=params, headers=EASTMONEY_HEADERS, timeout=12)
        resp.raise_for_status()
        data = resp.json()
    except Exception as e:
        print(f"[错误] 请求东方财富估值接口失败: {e}")
        return {}

    if not data or not data.get("Success") or "Datas" not in data:
        return {}

    quotes = {}
    for item in data["Datas"]:
        code = str(item.get("FCODE", "")).strip()
        gszzl = item.get("GSZZL")
        gsz = item.get("GSZ")
        gztime = item.get("GZTIME", "")

        est_rate = None
        if gszzl is not None and gszzl != "":
            try:
                est_rate = float(gszzl)
            except ValueError:
                pass

        est_nav = None
        if gsz is not None and gsz != "":
            try:
                est_nav = float(gsz)
            except ValueError:
                pass

        quotes[code] = {
            "code": code,
            "name": str(item.get("SHORTNAME", "")).strip(),
            "est_nav": est_nav,
            "est_rate": est_rate,
            "gztime": gztime,
            "nav": float(item["NAV"]) if item.get("NAV") else None,
            "nav_date": item.get("PDATE", ""),
        }
    return quotes


def fetch_sina_quotes(codes: list[str]) -> dict[str, dict]:
    """批量拉取新浪财经实时估值接口 (fu_{code})。"""
    if not codes:
        return {}

    list_param = ",".join([f"fu_{code}" for code in codes])
    url = f"https://hq.sinajs.cn/list={list_param}"
    headers = {
        "Referer": "https://finance.sina.com.cn",
        "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148",
    }
    try:
        resp = requests.get(url, headers=headers, timeout=10)
        resp.encoding = "gbk"
        text = resp.text
    except Exception as e:
        print(f"[错误] 请求新浪估值接口失败: {e}")
        return {}

    quotes = {}
    pattern = re.compile(r'var hq_str_fu_(\d+)="([^"]*)";')
    for match in pattern.finditer(text):
        code = match.group(1)
        raw_val = match.group(2).strip()
        if not raw_val:
            continue
        parts = raw_val.split(",")
        if len(parts) < 8:
            continue
        try:
            est_nav = float(parts[2]) if parts[2] else None
        except ValueError:
            est_nav = None

        try:
            nav = float(parts[3]) if parts[3] else None
        except ValueError:
            nav = None

        try:
            est_rate = float(parts[6]) if parts[6] else None
        except ValueError:
            est_rate = None

        date_str = parts[7].strip() if len(parts) > 7 else ""
        time_str = parts[1].strip() if len(parts) > 1 else ""
        gztime = f"{date_str} {time_str}".strip() if (date_str or time_str) else ""

        quotes[code] = {
            "code": code,
            "name": parts[0].strip(),
            "est_nav": est_nav,
            "est_rate": est_rate,
            "gztime": gztime,
            "nav": nav,
            "nav_date": date_str,
        }
    return quotes


def fetch_target_etf_quotes(
    codes: list[str],
    base_quotes: dict[str, dict] | None = None,
) -> dict[str, dict]:
    """拉取联接基金对应的场内目标 ETF 实时价及隔夜纳指 100 收盘涨跌幅（腾讯行情免 Referer）。"""
    mapped_codes = [c for c in codes if c in TARGET_ETF_MAP]
    if not mapped_codes:
        return {}

    tickers = sorted({TARGET_ETF_MAP[c][0] for c in mapped_codes})
    url = f"https://qt.gtimg.cn/q={','.join(tickers)}"
    try:
        resp = requests.get(url, timeout=10)
        resp.raise_for_status()
        resp.encoding = "gbk"
        text = resp.text
    except Exception as e:
        print(f"[警告] 请求腾讯场内ETF/指数行情失败: {e}")
        return {}

    raw_by_ticker: dict[str, str] = {}
    for match in re.finditer(r'v_([A-Za-z0-9_]+)="([^"]*)";', text):
        raw_by_ticker[match.group(1)] = match.group(2).strip()

    quotes: dict[str, dict] = {}
    for code in mapped_codes:
        ticker, ratio, source_label = TARGET_ETF_MAP[code]
        raw = raw_by_ticker.get(ticker, "")
        if not raw:
            continue
        parts = raw.split("~")
        base = (base_quotes or {}).get(code, {})
        prev_nav = base.get("nav")
        base_name = base.get("name", "")

        if ticker.startswith(("sh", "sz")):
            if len(parts) <= 32:
                continue
            try:
                etf_pct = float(parts[32])
            except ValueError:
                continue
            ts = parts[30].strip() if len(parts) > 30 else ""
            if len(ts) >= 14 and ts[:14].isdigit():
                gztime = f"{ts[0:4]}-{ts[4:6]}-{ts[6:8]} {ts[8:10]}:{ts[10:12]}:{ts[12:14]}"
            elif len(ts) >= 8 and ts[:8].isdigit():
                gztime = f"{ts[0:4]}-{ts[4:6]}-{ts[6:8]}"
            else:
                gztime = ""
            est_rate = round(etf_pct * ratio, 2)
            est_nav = (
                round(prev_nav * (1.0 + est_rate / 100.0), 4)
                if prev_nav and prev_nav > 0
                else None
            )
            quotes[code] = {
                "code": code,
                "name": base_name or parts[1].strip(),
                "est_nav": est_nav,
                "est_rate": est_rate,
                "gztime": gztime,
                "nav": prev_nav,
                "nav_date": base.get("nav_date", ""),
                "quote_source": source_label,
                "underlying": ticker,
                "is_domestic_live": True,
            }
        elif ticker.startswith("s_us"):
            if len(parts) <= 5:
                continue
            try:
                idx_pct = float(parts[5])
            except ValueError:
                continue
            est_rate = round(idx_pct * ratio, 2)
            est_nav = (
                round(prev_nav * (1.0 + est_rate / 100.0), 4)
                if prev_nav and prev_nav > 0
                else None
            )
            quotes[code] = {
                "code": code,
                "name": base_name or parts[1].strip(),
                "est_nav": est_nav,
                "est_rate": est_rate,
                "gztime": "隔夜美股收盘",
                "nav": prev_nav,
                "nav_date": base.get("nav_date", ""),
                "quote_source": source_label,
                "underlying": ticker,
                "is_domestic_live": False,
            }

    return quotes


def fetch_realtime_quotes(codes: list[str], use_target_etf: bool = False) -> dict[str, dict]:
    """批量拉取实时估值。默认保持东财+新浪双源；use_target_etf=True 时优先叠加场内目标 ETF / 隔夜纳指。"""
    if not codes:
        return {}

    quotes = fetch_eastmoney_quotes(codes)
    if use_target_etf:
        etf_quotes = fetch_target_etf_quotes(codes, quotes)
        for c, e_q in etf_quotes.items():
            if c not in quotes:
                quotes[c] = e_q
            else:
                merged = quotes[c]
                merged["est_rate"] = e_q["est_rate"]
                if e_q.get("est_nav") is not None:
                    merged["est_nav"] = e_q["est_nav"]
                if e_q.get("gztime"):
                    merged["gztime"] = e_q["gztime"]
                merged["quote_source"] = e_q["quote_source"]
                merged["underlying"] = e_q["underlying"]
                merged["is_domestic_live"] = e_q["is_domestic_live"]
                if not merged.get("name") and e_q.get("name"):
                    merged["name"] = e_q["name"]

    missing_codes = [
        c for c in codes
        if c not in quotes or quotes[c].get("est_rate") is None or not quotes[c].get("gztime")
    ]
    if missing_codes:
        sina_quotes = fetch_sina_quotes(missing_codes)
        for c, s_q in sina_quotes.items():
            if use_target_etf:
                s_q = dict(s_q)
                s_q.setdefault("quote_source", "前十重仓股估算(仅供参考，以晚间净值为准)")
                s_q.setdefault("is_domestic_live", True)
            if c not in quotes:
                quotes[c] = s_q
            else:
                em_q = quotes[c]
                if em_q.get("est_rate") is None and s_q.get("est_rate") is not None:
                    em_q["est_rate"] = s_q["est_rate"]
                    if use_target_etf and not em_q.get("quote_source"):
                        em_q["quote_source"] = s_q.get("quote_source", "")
                        em_q["is_domestic_live"] = s_q.get("is_domestic_live", True)
                if em_q.get("est_nav") is None and s_q.get("est_nav") is not None:
                    em_q["est_nav"] = s_q["est_nav"]
                if not em_q.get("gztime") and s_q.get("gztime"):
                    em_q["gztime"] = s_q["gztime"]
                if not em_q.get("name") and s_q.get("name"):
                    em_q["name"] = s_q["name"]
                if not em_q.get("nav") and s_q.get("nav"):
                    em_q["nav"] = s_q["nav"]

    return quotes


# ── 状态防重 ──────────────────────────────────────────

def load_state() -> dict:
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {}


def save_state(state: dict) -> None:
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"[警告] 保存告警状态文件失败: {e}")


def export_quotes_snapshot(quotes: dict[str, dict], output_path: str | None = None) -> str:
    """将最新实时估值快照导出为供 Pages 静态加载的 data/quotes.json。"""
    if output_path is None:
        base_dir = os.path.dirname(os.path.abspath(__file__))
        output_path = os.path.join(base_dir, "fund-alert-pages", "data", "quotes.json")

    try:
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        payload = {
            "updated_at": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
            "source": "cloud-actions",
            "quotes": quotes,
        }
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        print(f"[行情快照] 已导出 {len(quotes)} 只基金估值至 {output_path}")
    except Exception as e:
        print(f"[警告] 导出行情快照失败: {e}")
    return output_path


# ── Bark 推送 ─────────────────────────────────────────

def send_bark_alert(
    title: str,
    body: str,
    url: str | None = None,
    level: str = "timeSensitive",
    group: str = "基金盘中提醒",
) -> bool:
    """通过Bark标准URL发送完整标题和正文，并检查业务返回码。"""
    if not BARK_URL:
        print("[警告] 未配置 BARK_URL，跳过推送")
        return False

    target_url = url or PAGES_URL
    parsed = urllib.parse.urlparse(BARK_URL)
    key = [part for part in parsed.path.split("/") if part][0] if parsed.path else ""
    if not key:
        print("[错误] BARK_URL 中未找到有效 Key")
        return False

    base_url = f"{parsed.scheme}://{parsed.netloc}"
    endpoint = (
        f"{base_url}/{urllib.parse.quote(urllib.parse.unquote(key), safe='')}"
        f"/{urllib.parse.quote(title, safe='')}/{urllib.parse.quote(body, safe='')}"
    )
    params = {
        "group": group,
        "level": level,
        "icon": "https://www.eastmoney.com/favicon.ico",
    }
    if target_url:
        params["url"] = target_url

    try:
        resp = requests.get(endpoint, params=params, timeout=10, allow_redirects=False)
        if resp.status_code != 200:
            print(f"[错误] Bark推送HTTP状态={resp.status_code}（不自动跟随重定向）")
            return False
        result = resp.json()
        code = result.get("code")
        if code != 200:
            print(f"[错误] Bark业务返回码={code!r}")
            return False
        print(f"[Bark] HTTP=200，业务码=200，level={level}，标题{len(title)}字，正文{len(body)}字")
        return True
    except (requests.RequestException, ValueError) as e:
        # 请求异常可能包含设备密钥，仅记录异常类型。
        print(f"[错误] Bark请求或响应解析失败: {type(e).__name__}")
        return False


# ── 交易流水读取与在途 / 7 天免罚测算 ──────────────────────────

def _get_ref_nav(fund: dict, quote: dict | None) -> float:
    """获取参考净值：优先盘中估值净值 -> 最新确认净值 -> Notion 缓存当前净值。"""
    q = quote or {}
    for candidate in (q.get("est_nav"), q.get("nav"), fund.get("prev_nav")):
        val = _safe_float(candidate, 0.0)
        if val > 0:
            return val
    return 0.0


def _fund_threshold(fund: dict) -> float:
    layer = fund.get("asset_layer", "")
    name = fund.get("fund_name", "")
    code = fund.get("fund_code", "")
    if layer == "债券层":
        return BOND_ALERT_THRESHOLD
    if is_us_qdii_fund(name, code):
        return QDII_ALERT_THRESHOLD
    return STOCK_ALERT_THRESHOLD


def _parse_dca_multiplier(dca_suggestion: str) -> float:
    text = (dca_suggestion or "").strip()
    if text.endswith("%"):
        return _safe_float(text[:-1], 100.0) / 100.0
    return 1.0


def fetch_recent_trades(limit: int = 100) -> list[dict]:
    """查询 Notion 交易流水数据库最近记录；缺配置或异常时降级返回空列表。"""
    if not NOTION_TOKEN:
        print("[警告] 未配置 NOTION_TOKEN，跳过交易流水查询")
        return []

    url = f"https://api.notion.com/v1/databases/{NOTION_TRADES_DATABASE_ID}/query"
    payload = {
        "page_size": limit,
        "sorts": [{"property": "日期", "direction": "descending"}],
    }
    try:
        resp = requests.post(url, headers=_notion_headers(), json=payload, timeout=15)
        resp.raise_for_status()
        data = resp.json()
        return data.get("results", []) or []
    except Exception as e:
        print(f"[警告] 查询 Notion 交易流水失败，已降级为空流水: {type(e).__name__}: {e}")
        return []


def analyze_recent_trades(
    funds: list[dict],
    trades: list[dict],
    quotes: dict[str, dict],
    today_date: date,
) -> dict[str, dict]:
    """计算每只基金的在途待确认金额、过期未更新待确认提醒、保守 7 天 FIFO 免罚上限，以及本月/本周已买总额。"""
    fund_by_page_id = {f["page_id"]: f for f in funds if f.get("page_id")}
    trades_by_code: dict[str, list[dict]] = {f["fund_code"]: [] for f in funds}
    week_start = today_date - timedelta(days=today_date.weekday())
    total_month_bought = 0.0
    total_week_bought = 0.0

    for page in trades or []:
        props = page.get("properties") or {}
        trade_type = ((props.get("类型") or {}).get("select") or {}).get("name", "").strip()
        status = ((props.get("状态") or {}).get("select") or {}).get("name", "").strip()
        trade_date = _parse_iso_date(((props.get("日期") or {}).get("date") or {}).get("start"))
        apply_date = _parse_iso_date(((props.get("买入时间") or {}).get("date") or {}).get("start")) or trade_date
        confirm_date = _parse_iso_date(((props.get("确认日期") or {}).get("date") or {}).get("start"))
        amount = _safe_float((props.get("金额") or {}).get("number"), 0.0)
        pending_amount = _safe_float((props.get("待确认金额") or {}).get("number"), 0.0)
        share_delta_raw = (props.get("份额变动") or {}).get("number")
        share_delta = _safe_float(share_delta_raw, 0.0) if share_delta_raw is not None else None
        raw_amount = pending_amount if pending_amount > 0 else abs(amount)

        # 组合级本月/本周买入总额（含已清仓或不在活跃列表里的历史基金流水，确保不超月度预算）
        if (
            trade_type == "买入"
            and trade_date is not None
            and trade_date.year == today_date.year
            and trade_date.month == today_date.month
            and raw_amount > 0
        ):
            total_month_bought += raw_amount
            if week_start <= trade_date <= today_date:
                total_week_bought += raw_amount

        rel_items = (props.get("基金") or {}).get("relation") or []
        matched_codes = {
            fund_by_page_id[rel.get("id")]["fund_code"]
            for rel in rel_items
            if isinstance(rel, dict) and rel.get("id") in fund_by_page_id
        }
        if not matched_codes:
            continue

        parsed = {
            "trade_type": trade_type,
            "status": status,
            "trade_date": trade_date,
            "apply_date": apply_date,
            "confirm_date": confirm_date,
            "raw_amount": raw_amount,
            "share_delta": share_delta,
        }
        for code in matched_codes:
            trades_by_code.setdefault(code, []).append(parsed)

    result: dict[str, dict] = {}
    for fund in funds:
        code = fund["fund_code"]
        name = fund["fund_name"]
        shares = _safe_float(fund.get("shares"), 0.0)
        ref_nav = _get_ref_nav(fund, (quotes or {}).get(code))
        rows = trades_by_code.get(code, [])

        snapshot_dates = [
            r["trade_date"]
            for r in rows
            if r["trade_type"] == "持仓快照"
            and r["status"] != "待确认"
            and r["trade_date"] is not None
        ]
        latest_snapshot_date = max(snapshot_dates) if snapshot_dates else None

        in_transit_buy = 0.0
        in_transit_sell = 0.0
        in_transit_count = 0
        stale_pending_count = 0
        today_buy_amount = 0.0
        week_buy_amount = 0.0
        month_buy_amount = 0.0
        locked_shares = 0.0
        is_qdii = is_us_qdii_fund(name, code)

        for r in rows:
            t_type = r["trade_type"]
            status = r["status"]
            t_date = r["trade_date"]
            raw_amt = r["raw_amount"]

            # 0) 当日/本周/本月已申购金额（用于限额扣减与周/月预算控速）
            if t_type == "买入" and t_date is not None and raw_amt > 0:
                if t_date == today_date:
                    today_buy_amount += raw_amt
                if t_date.year == today_date.year and t_date.month == today_date.month:
                    month_buy_amount += raw_amt
                    if week_start <= t_date <= today_date:
                        week_buy_amount += raw_amt

            # 1) 在途待确认调整：仅计入晚于最新持仓快照的待确认买卖
            if (
                status == "待确认"
                and t_type in ("买入", "卖出")
                and t_date is not None
                and (latest_snapshot_date is None or t_date > latest_snapshot_date)
            ):
                age_days = (today_date - t_date).days
                if 0 <= age_days <= 7:
                    if t_type == "买入":
                        in_transit_buy += raw_amt
                    else:
                        in_transit_sell += raw_amt
                    in_transit_count += 1
                elif age_days > 7:
                    stale_pending_count += 1

            # 2) 保守 7 天 FIFO 锁仓检测：仅统计已反映在当前持有份额中的买入批次
            if t_type == "买入":
                is_reflected = (status != "待确认") or (
                    latest_snapshot_date is not None
                    and t_date is not None
                    and t_date <= latest_snapshot_date
                )
                if not is_reflected:
                    continue

                confirm_d = r["confirm_date"]
                apply_d = r["apply_date"]
                is_locked = False
                if confirm_d is not None:
                    # 今日申赎通常在 T+1 确认，持有天数 = (今日+1) - 确认日；<7 即锁定
                    is_locked = ((today_date + timedelta(days=1)) - confirm_d).days < 7
                elif apply_d is not None:
                    lock_window = 10 if is_qdii else 8
                    is_locked = (today_date - apply_d).days < lock_window
                else:
                    continue

                if is_locked:
                    s_delta = r["share_delta"]
                    if s_delta is not None and s_delta > 0:
                        lot_shares = s_delta
                    elif ref_nav > 0 and raw_amt > 0:
                        lot_shares = raw_amt / ref_nav
                    else:
                        lot_shares = 0.0
                    locked_shares += lot_shares

        net_in_transit = in_transit_buy - in_transit_sell
        penalty_free = max(0.0, shares - locked_shares)
        result[code] = {
            "net_in_transit_amount": round(net_in_transit, 2),
            "in_transit_buy": round(in_transit_buy, 2),
            "in_transit_sell": round(in_transit_sell, 2),
            "in_transit_count": in_transit_count,
            "today_buy_amount": round(today_buy_amount, 2),
            "week_buy_amount": round(week_buy_amount, 2),
            "month_buy_amount": round(month_buy_amount, 2),
            "has_stale_pending": stale_pending_count > 0,
            "stale_pending_count": stale_pending_count,
            "latest_snapshot_date": latest_snapshot_date.isoformat() if latest_snapshot_date else None,
            "locked_confirmed_shares": round(locked_shares, 4),
            "penalty_free_shares": round(penalty_free, 4),
        }

    result["__portfolio__"] = {
        "total_month_bought": round(total_month_bought, 2),
        "total_week_bought": round(total_week_bought, 2),
    }
    return result


# ── 盘中组合评估与分级止盈 ──────────────────────────────────

_BOUNDARY_EPS = 1e-9


def _compute_dca_suggestion(
    valuation: str,
    deviation: float,
    target_pct: float,
    suggestion: str = "持有",
) -> str:
    """统一口径定投倍率建议：目标0%、建议卖出或偏离 ≥ +REBALANCE_THRESHOLD 时一律暂停。"""
    if target_pct == 0 or suggestion == "建议卖出" or deviation >= REBALANCE_THRESHOLD - _BOUNDARY_EPS:
        return "暂停"

    underweight = deviation <= -REBALANCE_THRESHOLD + _BOUNDARY_EPS
    if valuation == "低估":
        return "200%" if underweight else "150%"
    if valuation == "高估":
        return "50%"
    return "150%" if underweight else "100%"


def evaluate_intraday_portfolio(
    funds: list[dict],
    quotes: dict[str, dict],
    trade_info: dict[str, dict] | None = None,
    allow_core_sell: bool | None = None,
) -> list[dict]:
    """结合盘中参考净值与在途待确认资金，计算同桶偏离、增量再平衡/止盈与定投倍率。"""
    core_sell = CORE_SELL_ENABLED if allow_core_sell is None else bool(allow_core_sell)
    prepared: list[dict] = []
    for fund in funds:
        code = fund["fund_code"]
        quote = (quotes or {}).get(code)
        info = (trade_info or {}).get(code) or (trade_info or {}).get(fund.get("page_id", "")) or {}
        shares = _safe_float(fund.get("shares"), 0.0)
        ref_nav = _get_ref_nav(fund, quote)
        net_in_transit = _safe_float(info.get("net_in_transit_amount"), 0.0)
        projected_value = max(0.0, shares * ref_nav + net_in_transit)
        locked_shares = _safe_float(info.get("locked_confirmed_shares"), 0.0)
        penalty_free = (
            _safe_float(info.get("penalty_free_shares"), 0.0)
            if "penalty_free_shares" in info
            else max(0.0, shares - locked_shares)
        )
        target_pct = _safe_float(
            fund["target_pct"] if "target_pct" in fund else fund.get("target_ratio", 0.0),
            0.0,
        )
        has_target = bool(fund["has_target"]) if "has_target" in fund else (target_pct > 0)
        valuation_signal = (fund.get("valuation_signal") or "暂无").strip() or "暂无"

        prepared.append({
            **fund,
            "target_pct": target_pct,
            "has_target": has_target,
            "valuation_signal": valuation_signal,
            "ref_nav": round(ref_nav, 4),
            "projected_value": projected_value,
            "net_in_transit_amount": round(net_in_transit, 2),
            "in_transit_buy": round(_safe_float(info.get("in_transit_buy"), 0.0), 2),
            "in_transit_sell": round(_safe_float(info.get("in_transit_sell"), 0.0), 2),
            "in_transit_count": int(info.get("in_transit_count", 0) or 0),
            "today_buy_amount": round(_safe_float(info.get("today_buy_amount"), 0.0), 2),
            "week_buy_amount": round(_safe_float(info.get("week_buy_amount"), 0.0), 2),
            "month_buy_amount": round(_safe_float(info.get("month_buy_amount"), 0.0), 2),
            "has_stale_pending": bool(info.get("has_stale_pending", False)),
            "stale_pending_count": int(info.get("stale_pending_count", 0) or 0),
            "locked_confirmed_shares": round(locked_shares, 4),
            "penalty_free_shares": round(penalty_free, 4),
            "threshold": _fund_threshold(fund),
            "est_rate": quote.get("est_rate") if quote else None,
        })

    total_value = sum(p["projected_value"] for p in prepared)

    role_groups: dict[str, list[int]] = {}
    for idx, p in enumerate(prepared):
        role = (p.get("role") or "").strip()
        if role and role not in EXCLUDED_BUCKET_ROLES:
            role_groups.setdefault(role, []).append(idx)

    shared_buckets: dict[int, tuple[list[int], float]] = {}
    for role, indices in role_groups.items():
        if len(indices) >= 2:
            group_target_pct = sum(prepared[i]["target_pct"] for i in indices)
            if group_target_pct > 0:
                for i in indices:
                    shared_buckets[i] = (indices, group_target_pct)

    evaluated: list[dict] = []
    for idx, p in enumerate(prepared):
        projected_value = p["projected_value"]
        target_pct = p["target_pct"]
        has_target = p["has_target"]
        val_sig = p["valuation_signal"]
        current_pct = (projected_value / total_value) if total_value > 0 else 0.0
        role = (p.get("role") or "").strip()
        bucket_is_shared = False

        if idx in shared_buckets:
            indices, group_target_pct = shared_buckets[idx]
            bucket_is_shared = True
            bucket_value = sum(prepared[i]["projected_value"] for i in indices)
            bucket_pct = (bucket_value / total_value) if total_value > 0 else 0.0
            bucket_target_pct = group_target_pct
            group_deviation = bucket_pct - group_target_pct
            group_diff_amount = bucket_value - (group_target_pct * total_value)

            # 同桶估值代表信号：优先采用有目标占比成员中的「高估」或非「暂无」信号
            active_sigs = [
                prepared[i]["valuation_signal"]
                for i in indices
                if prepared[i]["target_pct"] > 0 and prepared[i]["valuation_signal"] != "暂无"
            ]
            if "高估" in active_sigs:
                bucket_val = "高估"
            elif active_sigs:
                bucket_val = active_sigs[0]
            else:
                bucket_val = val_sig

            should_sell = core_sell and (
                group_deviation >= HARD_OVERWEIGHT_THRESHOLD - _BOUNDARY_EPS
                or (group_deviation > REBALANCE_THRESHOLD + _BOUNDARY_EPS and bucket_val == "高估")
            )
            deviation = group_deviation
            if target_pct == 0:
                if should_sell and bucket_value > 0 and projected_value > 0:
                    suggestion = "建议卖出"
                    rebalance_amount = group_diff_amount * (projected_value / bucket_value)
                else:
                    suggestion = "持有"
                    rebalance_amount = 0.0
            else:
                weight = target_pct / group_target_pct
                rebalance_amount = group_diff_amount * weight
                if group_deviation < -REBALANCE_THRESHOLD - _BOUNDARY_EPS:
                    suggestion = "建议买入"
                elif should_sell:
                    suggestion = "建议卖出" if projected_value > 0 else "持有"
                else:
                    suggestion = "持有"
        elif not has_target:
            bucket_value = projected_value
            bucket_pct = current_pct
            bucket_target_pct = target_pct
            bucket_val = val_sig
            deviation = current_pct - target_pct
            suggestion = "待确认"
            rebalance_amount = 0.0
        elif target_pct == 0:
            bucket_value = projected_value
            bucket_pct = current_pct
            bucket_target_pct = 0.0
            bucket_val = val_sig
            deviation = current_pct
            rebalance_amount = projected_value
            if role in SATELLITE_EXIT_ROLES:
                suggestion = "建议卖出" if projected_value > 0 else "持有"
            else:
                suggestion = "建议卖出" if current_pct > REBALANCE_THRESHOLD + _BOUNDARY_EPS else "持有"
        else:
            bucket_value = projected_value
            bucket_pct = current_pct
            bucket_target_pct = target_pct
            bucket_val = val_sig
            deviation = current_pct - target_pct
            rebalance_amount = deviation * total_value
            if deviation < -REBALANCE_THRESHOLD - _BOUNDARY_EPS:
                suggestion = "建议买入"
            elif core_sell and (
                deviation >= HARD_OVERWEIGHT_THRESHOLD - _BOUNDARY_EPS
                or (deviation > REBALANCE_THRESHOLD + _BOUNDARY_EPS and bucket_val == "高估")
            ):
                suggestion = "建议卖出" if projected_value > 0 else "持有"
            else:
                suggestion = "持有"

        dca_sug = _compute_dca_suggestion(val_sig, deviation, target_pct, suggestion)
        evaluated.append({
            **p,
            "current_pct": current_pct,
            "deviation": deviation,
            "bucket_value": bucket_value,
            "bucket_pct": bucket_pct,
            "bucket_target_pct": bucket_target_pct,
            "bucket_is_shared": bucket_is_shared,
            "bucket_valuation_signal": bucket_val,
            "suggestion": suggestion,
            "rebalance_amount": rebalance_amount,
            "dca_suggestion": dca_sug,
        })

    return evaluated


# ── 单基金异动提示 & 14:35 截单决策汇总 ─────────────────────────

def build_alert_message(
    name,
    code,
    est_rate,
    threshold,
    est_nav,
    quote_time,
    quote_source: str = "",
    decision_ctx: dict | None = None,
):
    direction = "up" if est_rate > 0 else "down"
    rate_str = f"{est_rate:+.2f}%"
    dir_cn = "涨幅" if direction == "up" else "跌幅"
    short_name = shorten_fund_name(name) if decision_ctx else name
    title = f"{short_name} {rate_str}（达{dir_cn}阈值）" if decision_ctx else f"{name} {rate_str}，已达{dir_cn}提醒阈值"

    if not decision_ctx:
        action_text = (
            "关注是否符合你的分批止盈或暂停买入计划"
            if direction == "up"
            else "关注是否符合你的分批买入或定投加仓计划"
        )
        excess = abs(est_rate) - threshold
        body_lines = [
            f"基金: {name} ({code})",
            f"当前涨跌幅: {rate_str}",
            f"触发条件: {dir_cn}≥{threshold:.2f}%",
            f"超出阈值: {excess:.2f}个百分点" if excess > 0 else "触发情况: 刚好达到阈值",
            f"操作提示: {action_text}",
            f"最新估值: {est_nav:.4f}",
            f"估值时间: {quote_time}",
        ]
        if quote_source:
            body_lines.append(f"估值来源: {quote_source}")
        if is_us_qdii_fund(name, code):
            body_lines.append("特别提醒: 海外标的白天处于休市期，盘中展示隔夜美股指数收盘实涨跌，实际净值以确认公告为准。")
        if PAGES_URL:
            body_lines.append(f"查看详情: {PAGES_URL}")
        return title, "\n".join(body_lines)

    target_pct = _safe_float(decision_ctx.get("target_pct"), 0.0)
    has_target = bool(decision_ctx.get("has_target", target_pct > 0))
    role = (decision_ctx.get("role") or "").strip()
    bucket_pct = _safe_float(decision_ctx.get("bucket_pct"), 0.0)
    bucket_target_pct = _safe_float(decision_ctx.get("bucket_target_pct"), 0.0)
    deviation = _safe_float(decision_ctx.get("deviation"), 0.0)
    val_sig = decision_ctx.get("valuation_signal") or "暂无"
    dca_sug = decision_ctx.get("dca_suggestion") or "100%"
    suggestion = decision_ctx.get("suggestion") or "持有"
    rebalance_amt = abs(_safe_float(decision_ctx.get("rebalance_amount"), 0.0))
    ref_nav = _safe_float(decision_ctx.get("ref_nav"), est_nav)
    penalty_free = _safe_float(decision_ctx.get("penalty_free_shares"), 0.0)
    monthly_dca = _safe_float(decision_ctx.get("monthly_dca"), 0.0)

    if role in SATELLITE_EXIT_ROLES and target_pct == 0 and has_target:
        action_text = f"可卖出 {penalty_free:,.2f} 份（以 14:35 操作单为准）"
    elif direction == "up":
        if suggestion == "建议卖出" and ref_nav > 0:
            exec_shares = min(rebalance_amt / ref_nav, penalty_free)
            approx_yuan = round(exec_shares * ref_nav)
            action_text = f"预计卖出 {exec_shares:,.2f} 份（约 ¥{approx_yuan:,.0f}）"
        elif deviation >= REBALANCE_THRESHOLD - _BOUNDARY_EPS:
            action_text = "超配暂停买入（主线不赎回）" if not CORE_SELL_ENABLED else "软超配，暂停定投不赎回"
        else:
            action_text = "未触发止盈，等 14:35 操作单"
    else:
        if suggestion == "建议买入":
            paced_hint = min(rebalance_amt, WEEKLY_BUY_BUDGET)
            action_text = f"低配待补仓（本周节奏约 ¥{paced_hint:,.0f}，以 14:35 为准）"
        elif deviation >= REBALANCE_THRESHOLD - _BOUNDARY_EPS or val_sig == "高估":
            action_text = "已超配/高估，按纪律不加"
        elif dca_sug == "暂停":
            action_text = "定投已暂停，暂不加仓"
        else:
            base_m = monthly_dca if monthly_dca > 0 else MONTHLY_BUY_BUDGET * max(target_pct, bucket_target_pct)
            amt = (base_m / 4.0) * _parse_dca_multiplier(dca_sug)
            action_text = f"参考加仓约 ¥{round(amt / 10.0) * 10:,.0f}（×{dca_sug}）"

    pos_line = (
        f"仓位: {bucket_pct * 100:.1f}% / {bucket_target_pct * 100:.1f}% ({deviation * 100:+.1f}%) | {val_sig}"
        if has_target
        else f"仓位: 卫星清退 | 估值 {val_sig}"
    )
    body_lines = [
        f"{short_name} ({code}) {rate_str}（估值 {est_nav:.4f}）",
        pos_line,
        f"提示: {action_text}",
    ]
    return title, "\n".join(body_lines)


def _bucket_key_for_item(item: dict) -> str:
    role = (item.get("role") or "").strip()
    if item.get("bucket_is_shared") and role:
        return role
    return item.get("fund_code", "")


def _resolve_daily_limit(
    item: dict,
    daily_limits: dict[str, float | None] | None = None,
    limit_resolver=None,
) -> float | None:
    """解析单只买入候选基金的单日申购限额（元）：Notion 列优先 -> resolver/测试映射 -> 东财页面 -> 默认兜底。"""
    if item.get("daily_limit") is not None:
        return max(0.0, _safe_float(item.get("daily_limit"), 0.0))
    code = item.get("fund_code", "")
    if limit_resolver is not None:
        val = limit_resolver(code)
        return max(0.0, _safe_float(val, 0.0)) if val is not None else None
    if daily_limits is not None:
        val = daily_limits.get(code, DEFAULT_DAILY_PURCHASE_LIMITS.get(code))
        return max(0.0, _safe_float(val, 0.0)) if val is not None else None
    return fetch_eastmoney_daily_limit(code)


def _round_to_ten(val: float) -> float:
    return round(val / 10.0) * 10.0 if val >= 10.0 else float(round(val))


def build_intraday_decision_summary(
    evaluated: list[dict],
    now: datetime,
    stale_pending_funds: list[str] | None = None,
    daily_limits: dict[str, float | None] | None = None,
    limit_resolver=None,
    monthly_budget: float | None = None,
    weekly_budget: float | None = None,
    portfolio_trade_meta: dict | None = None,
) -> dict:
    """生成极简可执行的 14:35 截单操作单（方案 A：主线只买不卖 + 月度预算控速 + 买元/卖份直白文案）。"""
    m_budget = MONTHLY_BUY_BUDGET if monthly_budget is None else max(0.0, float(monthly_budget))
    if weekly_budget is None:
        w_budget = round(m_budget / 4.0, 2) if monthly_budget is not None else WEEKLY_BUY_BUDGET
    else:
        w_budget = max(0.0, float(weekly_budget))

    if portfolio_trade_meta:
        month_bought_total = _safe_float(portfolio_trade_meta.get("total_month_bought"), 0.0)
        week_bought_total = _safe_float(portfolio_trade_meta.get("total_week_bought"), 0.0)
    else:
        month_bought_total = sum(_safe_float(x.get("month_buy_amount"), 0.0) for x in evaluated)
        week_bought_total = sum(_safe_float(x.get("week_buy_amount"), 0.0) for x in evaluated)

    month_remaining = max(0.0, m_budget - month_bought_total)
    week_envelope = min(w_budget, week_bought_total + month_remaining)
    running_month_remaining = month_remaining

    ordered = sorted(
        evaluated,
        key=lambda f: (
            -_safe_float(f.get("target_pct"), 0.0),
            -_safe_float(f.get("projected_value"), 0.0),
            f.get("fund_code", ""),
        ),
    )

    by_bucket: dict[str, list[dict]] = {}
    for item in ordered:
        by_bucket.setdefault(_bucket_key_for_item(item), []).append(item)

    buy_actions: list[dict] = []
    sell_actions: list[dict] = []
    active_buy_buckets: set[str] = set()
    active_sell_buckets: set[str] = set()

    # 1) 汇总低配核心桶并按周预算控速分配（权重 = 缺口金额 × 定投倍率）
    uw_buckets: list[dict] = []
    seen_uw: set[str] = set()
    for item in ordered:
        target_pct = _safe_float(item.get("target_pct"), 0.0)
        suggestion = item.get("suggestion", "持有")
        val_sig = item.get("valuation_signal", "暂无")
        dca_sug = item.get("dca_suggestion", "100%")
        bucket_key = _bucket_key_for_item(item)
        if target_pct > 0 and suggestion == "建议买入" and bucket_key not in seen_uw:
            seen_uw.add(bucket_key)
            members = by_bucket.get(bucket_key, [item])
            buyers = [
                m for m in members
                if _safe_float(m.get("target_pct"), 0.0) > 0
                and m.get("suggestion") == "建议买入"
                and m.get("valuation_signal", "暂无") != "高估"
                and m.get("dca_suggestion", "100%") != "暂停"
            ]
            if not buyers:
                continue
            gap = sum(abs(_safe_float(m.get("rebalance_amount"), 0.0)) for m in buyers)
            if gap < 10.0:
                continue
            mult = max(_parse_dca_multiplier(buyers[0].get("dca_suggestion", "100%")), 0.1)
            bucket_week_bought = sum(_safe_float(m.get("week_buy_amount"), 0.0) for m in members)
            uw_buckets.append({
                "bucket_key": bucket_key,
                "active_buyers": buyers,
                "gap": gap,
                "mult": mult,
                "weight": gap * mult,
                "week_bought": bucket_week_bought,
            })

    if uw_buckets and running_month_remaining >= 10.0 and week_envelope >= 10.0:
        total_weight = sum(b["weight"] for b in uw_buckets)
        targets: list[float] = []
        for b in uw_buckets:
            raw_target = week_envelope if len(uw_buckets) == 1 else (week_envelope * b["weight"] / total_weight)
            targets.append(_round_to_ten(raw_target))
        # 四舍五入至 ¥10 后若略超本周预算，从最大份扣减差额
        overflow = sum(targets) - week_envelope
        if overflow > 0 and targets:
            max_i = max(range(len(targets)), key=lambda i: targets[i])
            targets[max_i] = max(0.0, targets[max_i] - overflow)

        for b, weekly_target in zip(uw_buckets, targets):
            active_buy_buckets.add(b["bucket_key"])
            bucket_week_rem = max(0.0, weekly_target - b["week_bought"])
            if bucket_week_rem < 10.0 or running_month_remaining < 10.0:
                continue
            buyers = b["active_buyers"]
            total_t = sum(_safe_float(m.get("target_pct"), 0.0) for m in buyers) or 1.0
            for m in buyers:
                if running_month_remaining < 1.0:
                    break
                m_code = m.get("fund_code", "")
                m_name = m.get("fund_name", "")
                share_ratio = _safe_float(m.get("target_pct"), 0.0) / total_t
                paced_amt = bucket_week_rem if len(buyers) == 1 else _round_to_ten(bucket_week_rem * share_ratio)
                raw_buy_amt = min(paced_amt, abs(_safe_float(m.get("rebalance_amount"), 0.0)), running_month_remaining)
                cap = _resolve_daily_limit(m, daily_limits=daily_limits, limit_resolver=limit_resolver)
                today_bought = _safe_float(m.get("today_buy_amount"), 0.0)
                capped = False
                if cap is not None:
                    remaining_quota = max(0.0, cap - today_bought)
                    if remaining_quota < 1.0:
                        continue
                    capped = raw_buy_amt > remaining_quota + 1e-6
                    buy_amt = round(min(raw_buy_amt, remaining_quota))
                else:
                    buy_amt = round(raw_buy_amt)
                if buy_amt < 1 or (buy_amt < 10 and not (cap is not None and cap <= 10.0)):
                    continue
                running_month_remaining = max(0.0, running_month_remaining - buy_amt)
                amt_str = f"买 ¥{buy_amt:,.0f}（今日限额）" if capped else f"买 ¥{buy_amt:,.0f}"
                text = f"🟢 买入｜{shorten_fund_name(m_name)} ({m_code})｜{amt_str}"
                buy_actions.append({
                    "type": "rebalance_buy",
                    "fund_code": m_code,
                    "bucket": b["bucket_key"],
                    "amount": float(buy_amt),
                    "capped": capped,
                    "text": text,
                })

    # 2) 大跌战术加仓 + 3) 核心止盈卖出（仅方案 B） + 4) 卫星清退（全解锁飘红或冲高）
    for item in ordered:
        code = item.get("fund_code", "")
        name = item.get("fund_name", "")
        role = (item.get("role") or "").strip()
        target_pct = _safe_float(item.get("target_pct"), 0.0)
        has_target = bool(item.get("has_target", target_pct > 0))
        shares = _safe_float(item.get("shares"), 0.0)
        projected_value = _safe_float(item.get("projected_value"), 0.0)
        deviation = _safe_float(item.get("deviation"), 0.0)
        suggestion = item.get("suggestion", "持有")
        val_sig = item.get("valuation_signal", "暂无")
        dca_sug = item.get("dca_suggestion", "100%")
        est_rate = item.get("est_rate")
        threshold = _safe_float(item.get("threshold"), STOCK_ALERT_THRESHOLD)
        monthly_dca = _safe_float(item.get("monthly_dca"), 0.0)
        locked = _safe_float(item.get("locked_confirmed_shares"), 0.0)
        penalty_free = _safe_float(item.get("penalty_free_shares"), max(0.0, shares - locked))
        bucket_key = _bucket_key_for_item(item)
        bucket_members = by_bucket.get(bucket_key, [item])
        is_shared = bool(item.get("bucket_is_shared"))

        # 2) 核心桶大跌战术加仓（非低配、未超配、非高估且本月还有余额）
        if (
            target_pct > 0
            and est_rate is not None
            and est_rate <= -threshold
            and suggestion != "建议买入"
            and deviation < REBALANCE_THRESHOLD - _BOUNDARY_EPS
            and val_sig != "高估"
            and dca_sug != "暂停"
            and bucket_key not in active_buy_buckets
            and running_month_remaining >= 10.0
        ):
            active_buy_buckets.add(bucket_key)
            if monthly_dca > 0:
                base_amt = (monthly_dca / 4.0) * _parse_dca_multiplier(dca_sug)
            else:
                b_target = max(target_pct, _safe_float(item.get("bucket_target_pct"), target_pct))
                base_amt = _round_to_ten((m_budget * b_target / 4.0) * _parse_dca_multiplier(dca_sug))
            raw_amt = min(base_amt, running_month_remaining)
            cap = _resolve_daily_limit(item, daily_limits=daily_limits, limit_resolver=limit_resolver)
            today_bought = _safe_float(item.get("today_buy_amount"), 0.0)
            capped = False
            if cap is not None:
                remaining_quota = max(0.0, cap - today_bought)
                if remaining_quota < 1.0:
                    continue
                capped = raw_amt > remaining_quota + 1e-6
                buy_amt = round(min(raw_amt, remaining_quota))
            else:
                buy_amt = round(raw_amt)
            if buy_amt >= 1 and not (buy_amt < 10 and not (cap is not None and cap <= 10.0)):
                running_month_remaining = max(0.0, running_month_remaining - buy_amt)
                amt_str = f"买 ¥{buy_amt:,.0f}（今日限额）" if capped else f"买 ¥{buy_amt:,.0f}"
                text = f"🟢 买入｜{shorten_fund_name(name)} ({code})｜{amt_str}"
                buy_actions.append({
                    "type": "tactical_buy",
                    "fund_code": code,
                    "bucket": bucket_key,
                    "amount": float(buy_amt),
                    "multiplier": dca_sug,
                    "capped": capped,
                    "text": text,
                })

        # 3) 核心桶硬超配或超配高估止盈卖出（仅在 allow_core_sell=True / 方案 B 时出现）
        if suggestion == "建议卖出" and (target_pct > 0 or is_shared or role not in SATELLITE_EXIT_ROLES):
            if has_target and bucket_key not in active_sell_buckets:
                active_sell_buckets.add(bucket_key)
                sell_members = [m for m in bucket_members if m.get("suggestion") == "建议卖出"]
                for m in sell_members:
                    m_code = m.get("fund_code", "")
                    m_name = m.get("fund_name", "")
                    m_nav = _safe_float(m.get("ref_nav"), 0.0)
                    if m_nav <= 0:
                        continue
                    m_shares = _safe_float(m.get("shares"), 0.0)
                    m_locked = _safe_float(m.get("locked_confirmed_shares"), 0.0)
                    desired_sell_amt = abs(_safe_float(m.get("rebalance_amount"), 0.0))
                    desired_shares = desired_sell_amt / m_nav
                    m_free = _safe_float(m.get("penalty_free_shares"), 0.0)
                    exec_shares = min(desired_shares, m_free)
                    if exec_shares <= 0.01 or (exec_shares * m_nav) < 10.0:
                        continue
                    approx_yuan = round(exec_shares * m_nav)
                    is_full = m_locked <= 0.0 and m_shares > 0 and exec_shares >= m_shares - 0.01
                    tag, verb = ("清仓", "全部卖出") if is_full else ("减仓", "部分卖出")
                    text = f"🔴 {tag}｜{shorten_fund_name(m_name)} ({m_code})｜{verb} {exec_shares:,.2f} 份（约 ¥{approx_yuan:,.0f}）"
                    sell_actions.append({
                        "type": "rebalance_sell",
                        "fund_code": m_code,
                        "bucket": bucket_key,
                        "shares": round(exec_shares, 2),
                        "amount": float(approx_yuan),
                        "text": text,
                    })
            continue

        # 4) 卫星清退 / 待清退：仅在冲高 ≥ 阈值 或 全解锁且当日飘红 时上单，其余静默不汇报
        if role in SATELLITE_EXIT_ROLES and target_pct == 0 and has_target and shares > 0:
            is_surge = est_rate is not None and est_rate >= threshold
            is_unlocked_green = (
                locked <= 0.0
                and penalty_free > 0.01
                and est_rate is not None
                and est_rate > 0
            )
            if (is_surge or is_unlocked_green) and penalty_free > 0.01:
                ref_nav = _safe_float(item.get("ref_nav"), 0.0)
                approx_yuan = round(penalty_free * ref_nav) if ref_nav > 0 else round(projected_value)
                tag, verb = ("清仓", "全部卖出") if locked <= 0.0 else ("减仓", "部分卖出")
                text = f"🔴 {tag}｜{shorten_fund_name(name)} ({code})｜{verb} {penalty_free:,.2f} 份（约 ¥{approx_yuan:,.0f}）"
                sell_actions.append({
                    "type": "satellite_exit",
                    "fund_code": code,
                    "bucket": bucket_key,
                    "shares": round(penalty_free, 2),
                    "amount": float(approx_yuan),
                    "text": text,
                })

    actions = buy_actions + sell_actions

    if stale_pending_funds is None:
        stale_list = [
            f"{shorten_fund_name(item['fund_name'])}({item['fund_code']})"
            for item in evaluated
            if int(item.get("stale_pending_count", 0) or 0) > 0
        ]
    else:
        stale_list = list(stale_pending_funds)
    stale_line = (
        f"⚠️ 待确认超7天: {'、'.join(stale_list)}，请补快照"
        if stale_list
        else ""
    )

    budget_tag = f"本月已投 ¥{month_bought_total:,.0f}/¥{m_budget:,.0f}"
    has_action = bool(actions)
    level = "timeSensitive" if has_action else "passive"
    if has_action:
        title = f"【14:35操作单】今日 {len(actions)} 笔（{budget_tag}）"
        concise_lines = [a["text"] for a in actions]
    else:
        title = "【14:35巡检】今日无操作（本月额度已满）" if month_remaining < 10.0 else "【14:35巡检】今日无操作"
        concise_lines = [f"今日无需买卖（{budget_tag}）。"]

    if stale_line:
        concise_lines.append(stale_line)

    bark_body = "\n".join(concise_lines)
    ts_label = now.strftime("%Y-%m-%d %H:%M")
    notion_block = "\n".join([
        "———————————————————————————",
        f"{DECISION_HEADER_PREFIX} {ts_label}（{budget_tag}）：",
        *concise_lines,
    ])

    return {
        "has_action": has_action,
        "level": level,
        "title": title,
        "bark_body": bark_body,
        "notion_block": notion_block,
        "actions": actions,
    }


def _strip_decision_block(text: str) -> str:
    """移除旧版 HTML 注释决策块与新版分隔线决策块，保留策略前缀和市场温度。"""
    pattern = re.compile(
        re.escape(INTRADAY_DECISION_START) + r".*?" + re.escape(INTRADAY_DECISION_END) + r"\n?",
        re.DOTALL,
    )
    cleaned = pattern.sub("", text or "")
    lines = cleaned.splitlines()
    kept: list[str] = []
    skipping = False
    for line in lines:
        stripped = line.strip()
        if not skipping and stripped.startswith(DECISION_HEADER_PREFIX):
            if kept and kept[-1].strip().startswith("———"):
                kept.pop()
            skipping = True
            continue
        if skipping:
            if stripped.startswith("———") or stripped.startswith("📊 市场温度") or stripped == MARKET_CALLOUT_MARKER:
                skipping = False
                kept.append(line)
            continue
        kept.append(line)
    return "\n".join(kept)


def _fit_notion_description(
    strategy_text: str,
    notion_block: str,
    market_tail: str,
    max_len: int = 1840,
) -> str:
    """组装 Notion 描述区并保证总长度严格 < 1850 字符，不输出外露 HTML 决策注释标记。"""
    # 若传入仍带有旧版注释标记，先剥离以保持 Notion 展示清爽
    clean_lines = [
        line for line in notion_block.splitlines()
        if line.strip() not in (INTRADAY_DECISION_START, INTRADAY_DECISION_END)
    ]
    notion_block = "\n".join(clean_lines).strip()

    def join_parts(s_part: str, d_part: str, m_part: str) -> str:
        items = []
        if s_part:
            items.append(s_part)
        items.append(MARKET_CALLOUT_MARKER)
        items.append(d_part)
        if m_part:
            items.append(m_part)
        return "\n".join(items)

    combined = join_parts(strategy_text, notion_block, market_tail)
    if len(combined) <= max_len:
        return combined

    # 1) 优先压缩决策块正文行，保留分隔线与标题行
    d_lines = notion_block.splitlines()
    header_idx = next((i for i, line in enumerate(d_lines) if line.strip().startswith(DECISION_HEADER_PREFIX)), 0)
    header_lines = d_lines[:header_idx + 1]
    body_lines = d_lines[header_idx + 1:]
    while body_lines and len(join_parts(strategy_text, "\n".join([*header_lines, *body_lines, "…(已截断)"]), market_tail)) > max_len:
        body_lines.pop()
    if len(body_lines) < len(d_lines[header_idx + 1:]):
        notion_block = "\n".join([*header_lines, *body_lines, "…(已截断)"])
    combined = join_parts(strategy_text, notion_block, market_tail)
    if len(combined) <= max_len:
        return combined

    # 2) 若仍超限，裁剪下方市场温度尾部
    if market_tail:
        budget = max_len - len(join_parts(strategy_text, notion_block, "")) - 1
        if budget > 20:
            market_tail = market_tail[:budget - 6].rstrip() + "\n…(已截断)"
        else:
            market_tail = ""
        combined = join_parts(strategy_text, notion_block, market_tail)
        if len(combined) <= max_len:
            return combined

    # 3) 兜底裁剪策略前缀
    budget = max_len - len(join_parts("", notion_block, "")) - 1
    strategy_text = strategy_text[:max(0, budget)].rstrip() if budget > 0 else ""
    combined = join_parts(strategy_text, notion_block, "")
    if len(combined) <= max_len:
        return combined

    minimal_lines = header_lines or notion_block.splitlines()[:2]
    minimal_budget = max_len - len(MARKET_CALLOUT_MARKER) - 4
    head = "\n".join(minimal_lines)[:max(0, minimal_budget)]
    return f"{MARKET_CALLOUT_MARKER}\n{head}"[:max_len]


def _sync_parent_page_decision_callout(db_json: dict, new_desc: str) -> None:
    """将更新后的描述镜像同步到父页面策略段落（仅更新现有块，不创建/重复创建 Embed）。"""
    try:
        parent = db_json.get("parent") or {}
        parent_id = parent.get("block_id") or parent.get("page_id")
        if not parent_id:
            return

        children_resp = requests.get(
            f"https://api.notion.com/v1/blocks/{parent_id}/children?page_size=100",
            headers=_notion_headers(),
            timeout=10,
        )
        if children_resp.status_code == 404:
            print("  [提示] 父页面未授权，跳过决策汇总页面正文同步")
            return
        children_resp.raise_for_status()
        children = children_resp.json().get("results", [])

        marker_block = None
        fallback_block = None
        for block in children:
            b_type = block.get("type", "")
            if b_type not in ("paragraph", "callout"):
                continue
            payload = block.get(b_type) or {}
            rich = payload.get("rich_text") or []
            text = "".join(part.get("plain_text", "") for part in rich if isinstance(part, dict))
            if MARKET_CALLOUT_MARKER in text and marker_block is None:
                marker_block = block
            elif fallback_block is None and (
                "🎯 长期投资配置方案" in text
                or "📊 市场温度" in text
                or DECISION_HEADER_PREFIX in text
            ):
                fallback_block = block

        target = marker_block or fallback_block
        if not target:
            print("  [提示] 未找到父页面策略说明块，跳过镜像更新（不新建块）")
            return

        b_type = target["type"]
        resp = requests.patch(
            f"https://api.notion.com/v1/blocks/{target['id']}",
            headers=_notion_headers(),
            json={b_type: {"rich_text": [{"type": "text", "text": {"content": new_desc[:1849]}}]}},
            timeout=10,
        )
        resp.raise_for_status()
        print("  [OK] 父页面策略说明块已同步午盘截单决策")
    except Exception as e:
        print(f"  [警告] 同步父页面决策汇总失败: {type(e).__name__}: {e}")


def has_today_notion_decision(today_str: str) -> bool:
    """检查 Notion 数据库描述区是否已写入当日午盘截单决策（跨环境防重兜底）。"""
    if not NOTION_TOKEN:
        return False
    try:
        resp = requests.get(
            f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}",
            headers=_notion_headers(),
            timeout=10,
        )
        if resp.status_code != 200:
            return False
        desc = "".join(
            b.get("plain_text", "") for b in resp.json().get("description", [])
        )
        return f"{DECISION_HEADER_PREFIX} {today_str}" in desc
    except Exception as e:
        print(f"[警告] 检查 Notion 当日决策状态失败: {type(e).__name__}")
        return False


def sync_notion_intraday_decision(notion_block: str, today_str: str) -> bool:
    """将 14:35 决策块写入 Notion 描述区并镜像至父页面策略块，保留策略前缀与市场温度。"""
    if not NOTION_TOKEN:
        print("[警告] 未配置 NOTION_TOKEN，跳过 Notion 决策汇总写入")
        return False

    try:
        db_resp = requests.get(
            f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}",
            headers=_notion_headers(),
            timeout=10,
        )
        db_resp.raise_for_status()
        db_json = db_resp.json()
    except Exception as e:
        print(f"[警告] 读取 Notion 数据库描述失败: {type(e).__name__}: {e}")
        return False

    existing_desc = "".join(
        b.get("plain_text", "") for b in db_json.get("description", [])
    )

    if MARKET_CALLOUT_MARKER in existing_desc:
        prefix, rest = existing_desc.split(MARKET_CALLOUT_MARKER, 1)
        strategy_text = _strip_decision_block(prefix).rstrip()
        market_tail = _strip_decision_block(rest).strip()
    elif "📊 市场温度" in existing_desc:
        cleaned = _strip_decision_block(existing_desc)
        lines = cleaned.splitlines()
        split_idx = next((i for i, line in enumerate(lines) if "📊 市场温度" in line), len(lines))
        if split_idx > 0 and lines[split_idx - 1].startswith("———"):
            split_idx -= 1
        strategy_text = "\n".join(lines[:split_idx]).rstrip()
        market_tail = "\n".join(lines[split_idx:]).strip()
    else:
        strategy_text = _strip_decision_block(existing_desc).strip()
        market_tail = ""

    if not strategy_text:
        strategy_text = DEFAULT_STRATEGY_DESCRIPTION

    new_desc = _fit_notion_description(strategy_text, notion_block.strip(), market_tail, max_len=1840)

    try:
        patch_resp = requests.patch(
            f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}",
            headers=_notion_headers(),
            json={"description": [{"type": "text", "text": {"content": new_desc}}]},
            timeout=10,
        )
        if patch_resp.status_code != 200:
            print(f"[警告] 写入 Notion 描述区午盘决策失败: HTTP {patch_resp.status_code}")
            return False
    except Exception as e:
        print(f"[警告] 写入 Notion 描述区午盘决策异常: {type(e).__name__}: {e}")
        return False

    print(f"[OK] 午盘截单决策 ({today_str}) 已写入 Notion 描述区 ({len(new_desc)} 字符)")
    _sync_parent_page_decision_callout(db_json, new_desc)
    return True


def main():
    now = datetime.now(CST)
    if os.environ.get("TEST_NOTIFICATION", "false").lower() == "true":
        title, body = build_alert_message(
            "示例基金", "000000", -1.84, 1.50, 1.2345,
            now.strftime("%Y-%m-%d %H:%M:%S"),
            "测试示例数据",
        )
        if not send_bark_alert("【测试】" + title, "以下为示例数据，非真实行情。\n" + body):
            raise RuntimeError("Bark测试通知发送失败")
        print("[测试] Bark测试通知已提交，请在手机上确认标题和正文。")
        return

    today_str = now.strftime("%Y-%m-%d")
    print(f"[{now.strftime('%Y-%m-%d %H:%M:%S')}] 启动基金盘中监控检测...")

    if not FORCE_CHECK:
        if not is_cn_trade_day(now.date()):
            print(f"[休市] 今天 ({today_str}) 不是 A 股交易日，退出。")
            return

        is_trading, reason = is_trading_hours(now)
        if not is_trading:
            print(f"[休市] 当前不在交易时段: {reason}，退出。")
            return
    else:
        print("[强制] FORCE_CHECK=true，跳过交易时段检查。")

    # 1. 获取 Notion 基金
    funds = get_notion_funds()
    if not funds:
        print("[提示] 未读取到 Notion 基金列表。")
        return

    # 主线与高目标占比基金优先处理，便于同指数 QDII 去重时优先以主线基金触发提醒
    funds.sort(key=lambda f: (-f.get("target_ratio", 0.0), -f.get("shares", 0.0), f["fund_code"]))

    print(f"[读取] 找到 {len(funds)} 只 Notion 活跃监控基金。")
    codes = [f["fund_code"] for f in funds]

    # 2. 获取实时估值（场内目标 ETF / 隔夜纳指优先，东财与新浪兜底）
    quotes = fetch_realtime_quotes(codes, use_target_etf=True)
    state = load_state()

    # 校验国内实时估值时间是否为今日，避免 A 股节假日因隔夜美股数据误触发
    has_today_quote = any(
        (q.get("gztime") or "").startswith(today_str)
        for q in quotes.values()
        if q.get("is_domestic_live", True)
    )
    if not FORCE_CHECK and quotes and not has_today_quote:
        print(f"[休市] 国内基金实时估值时间未更新为今日 ({today_str})，判定为非交易日或未开市，退出。")
        return

    # 导出实时行情快照供前端 Pages 看板容灾直读
    export_quotes_snapshot(quotes)

    # 3. 查询交易流水并评估盘中组合（在途调整 + 保守 7 天 FIFO 锁仓 + 同桶偏离）
    recent_trades = fetch_recent_trades(limit=100)
    trade_info = analyze_recent_trades(funds, recent_trades, quotes, now.date())
    evaluated = evaluate_intraday_portfolio(funds, quotes, trade_info=trade_info)
    eval_by_code = {item["fund_code"]: item for item in evaluated}
    stale_pending_funds = [
        f"{shorten_fund_name(item['fund_name'])}({item['fund_code']})"
        for item in evaluated
        if item.get("stale_pending_count", 0) > 0
    ]

    # 清理非当天的历史状态
    state = {k: v for k, v in state.items() if isinstance(v, dict) and v.get("date") == today_str}

    alerts_triggered = 0

    for fund in funds:
        code = fund["fund_code"]
        name = fund["fund_name"]
        quote = quotes.get(code)

        if not quote or quote.get("est_rate") is None:
            print(f"  [-] {name} ({code}): 暂无盘中估值")
            continue

        est_rate = quote["est_rate"]
        est_nav = _get_ref_nav(fund, quote)
        threshold = _fund_threshold(fund)

        direction = None
        if est_rate >= threshold:
            direction = "up"
        elif est_rate <= -threshold:
            direction = "down"

        rate_str = f"+{est_rate:.2f}%" if est_rate > 0 else f"{est_rate:.2f}%"
        src_hint = f" [{quote.get('quote_source')}]" if quote.get("quote_source") else ""
        print(f"  [>] {name} ({code}): 估值 {rate_str} (阈值 ±{threshold}%){src_hint}")

        if not direction:
            continue

        # 卫星清退旧基仅卖不买：静音所有下跌异动，且全锁定期内不推上涨提醒
        eval_item = eval_by_code.get(code) or {}
        is_satellite_exit = (
            (eval_item.get("role") or fund.get("role") or "").strip() in SATELLITE_EXIT_ROLES
            and _safe_float(eval_item.get("target_pct", fund.get("target_ratio")), 0.0) == 0.0
            and bool(eval_item.get("has_target", fund.get("has_target", False)))
        )
        if is_satellite_exit:
            if direction == "down":
                print(f"      ↳ 卫星清退只出不进，静音下跌提醒 ({rate_str})")
                continue
            if _safe_float(eval_item.get("penalty_free_shares"), 0.0) <= 0.01:
                print("      ↳ 卫星清退份额仍在7天锁定期内，静音上涨提醒")
                continue

        # 防重检测：同一方向当天默认只提醒一次，除非涨跌幅又进一步扩大 1.0%
        state_key = f"{code}:{direction}"
        last_alert = state.get(state_key)
        if last_alert:
            last_rate = last_alert.get("rate", 0.0)
            if abs(est_rate - last_rate) < 1.0:
                print(f"      ↳ 已于 {last_alert.get('time')} 提醒过 ({last_rate:+.2f}%)，变动不足 1%，跳过")
                continue

        # 同标的海外指数去重（如 3 只纳指 100 份额共用 s_usNDX，避免重复震动 3 次）
        underlying = quote.get("underlying", "")
        idx_key = f"idx:{underlying}:{direction}" if underlying.startswith("s_us") else ""
        if idx_key:
            last_idx_alert = state.get(idx_key)
            if last_idx_alert:
                last_idx_rate = last_idx_alert.get("rate", 0.0)
                if abs(est_rate - last_idx_rate) < 1.0:
                    print(f"      ↳ 同指数 ({underlying}) 已由主线基金于 {last_idx_alert.get('time')} 提醒过 ({last_idx_rate:+.2f}%)，跳过重复推送")
                    continue

        # 触发推送（附带实时桶仓位/估值/FIFO 上下文）
        title, body = build_alert_message(
            name,
            code,
            est_rate,
            threshold,
            est_nav,
            quote.get("gztime", now.strftime("%H:%M")),
            quote.get("quote_source", ""),
            decision_ctx=eval_by_code.get(code),
        )

        print(f"      ★ 触发提醒: {title}")
        success = send_bark_alert(title, body)
        if success:
            print("      ✓ Bark 推送成功")
            record = {
                "date": today_str,
                "time": now.strftime("%H:%M:%S"),
                "rate": est_rate,
            }
            state[state_key] = record
            if idx_key:
                state[idx_key] = record
            alerts_triggered += 1
        else:
            print("      ✗ Bark 推送失败")

    # 4. 14:35 截单前决策汇总（双层当日防重：本地状态 + Notion 描述区）
    if is_decision_window(now):
        already_sent_state = state.get("decision_summary", {}).get("date") == today_str
        already_sent_notion = (
            not FORCE_DECISION_SUMMARY
            and not already_sent_state
            and has_today_notion_decision(today_str)
        )
        if not FORCE_DECISION_SUMMARY and (already_sent_state or already_sent_notion):
            hit_src = "本地状态" if already_sent_state else "Notion描述区"
            print(f"[决策汇总] 今日 ({today_str}) 14:35 决策汇总已发送（命中{hit_src}防重），跳过。")
        else:
            summary = build_intraday_decision_summary(
                evaluated,
                now,
                stale_pending_funds=stale_pending_funds,
                portfolio_trade_meta=trade_info.get("__portfolio__"),
            )
            sync_notion_intraday_decision(summary["notion_block"], today_str)
            sent = send_bark_alert(
                summary["title"],
                summary["bark_body"],
                level=summary["level"],
                group="基金截单决策",
            )
            if sent:
                state["decision_summary"] = {
                    "date": today_str,
                    "time": now.strftime("%H:%M:%S"),
                    "level": summary["level"],
                }
                print(f"[决策汇总] Bark 推送成功 (level={summary['level']})")
            else:
                print("[决策汇总] Bark 推送失败")

    save_state(state)
    print(f"[完成] 检测结束，共触发并发送 {alerts_triggered} 条提醒。")


if __name__ == "__main__":
    main()
