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
BARK_URL = os.environ.get("BARK_URL", "").strip()
PAGES_URL = os.environ.get("PAGES_URL", "https://guoyingwei6.github.io/fund-monitor/").strip()

# 涨跌幅触发阈值（百分比），股票层默认 ±1.5%，债券层默认 ±0.5%，美股QDII默认 ±2.0%
STOCK_ALERT_THRESHOLD = float(os.environ.get("STOCK_ALERT_THRESHOLD", "1.5"))
BOND_ALERT_THRESHOLD = float(os.environ.get("BOND_ALERT_THRESHOLD", "0.5"))
QDII_ALERT_THRESHOLD = float(os.environ.get("QDII_ALERT_THRESHOLD", "2.0"))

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


def is_us_qdii_fund(name: str, code: str = "") -> bool:
    """判断是否为海外美股/QDII 基金（避免将“南方标普红利低波50”等 A 股红利基金误判为美股 QDII）。"""
    return (
        "QDII" in name
        or "纳斯达克" in name
        or "美股" in name
        or ("标普" in name and "红利" not in name and "A股" not in name)
    )


def _parse_target_ratio(prop: dict) -> float:
    """解析目标占比字段，兼容 rich_text（如 '15%'）和 number（如 0.15 或 15）。"""
    if not prop:
        return 0.0
    if prop.get("type") == "number" or "number" in prop:
        val = prop.get("number")
        if val is None:
            return 0.0
        try:
            num = float(val)
            return num / 100.0 if num > 1.0 else num
        except (TypeError, ValueError):
            return 0.0
    items = prop.get("rich_text", [])
    text = items[0]["plain_text"].strip() if items else ""
    if not text:
        return 0.0
    is_pct = text.endswith("%")
    try:
        num = float(text.rstrip("%").strip())
        return num / 100.0 if (is_pct or num > 1.0) else num
    except ValueError:
        return 0.0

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
    except Exception as e:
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


# ── Notion 读取 ────────────────────────────────────────

def get_notion_funds() -> list[dict]:
    """从 Notion 数据库读取当前需要监控的持仓基金（自动过滤已清仓且无目标占比的卫星基金）。"""
    if not NOTION_TOKEN:
        print("[错误] 未配置 NOTION_TOKEN")
        return []

    url = f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}/query"
    headers = {
        "Authorization": f"Bearer {NOTION_TOKEN}",
        "Notion-Version": "2022-06-28",
        "Content-Type": "application/json",
    }
    try:
        resp = requests.post(url, headers=headers, json={"page_size": 100}, timeout=15)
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
            return items[0]["plain_text"].strip() if items else ""

        def get_title(key):
            items = props.get(key, {}).get("title", [])
            return items[0]["plain_text"].strip() if items else ""

        def get_select(key):
            return (props.get(key, {}).get("select") or {}).get("name", "")

        fund_code = get_text("基金代码")
        fund_name = get_title("基金名称")
        asset_layer = get_select("资产层")
        role = get_select("功能定位")
        shares_prop = props.get("持有份额")
        shares_val = shares_prop.get("number") if shares_prop else None
        shares = float(shares_val) if shares_val is not None else 0.0
        target_ratio = _parse_target_ratio(props.get("目标占比", {}))

        if not (fund_code and fund_name):
            continue

        # 跳过已清仓且目标占比为 0 的历史卫星基金（如已卖出的 002611）
        if shares_prop is not None and shares <= 0 and target_ratio <= 0:
            print(f"  [跳过] {fund_name} ({fund_code}): 持有份额为 0 且目标占比为 0%")
            continue

        funds.append({
            "fund_code": fund_code,
            "fund_name": fund_name,
            "asset_layer": asset_layer,
            "role": role,
            "shares": shares,
            "target_ratio": target_ratio,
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

def send_bark_alert(title: str, body: str, url: str | None = None) -> bool:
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
        "group": "基金盘中提醒",
        "level": "timeSensitive",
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
        print(f"[Bark] HTTP=200，业务码=200，标题{len(title)}字，正文{len(body)}字")
        return True
    except (requests.RequestException, ValueError) as e:
        # 请求异常可能包含设备密钥，仅记录异常类型。
        print(f"[错误] Bark请求或响应解析失败: {type(e).__name__}")
        return False



# ── 主逻辑 ─────────────────────────────────────────────

def build_alert_message(name, code, est_rate, threshold, est_nav, quote_time, quote_source: str = ""):
    direction = "up" if est_rate > 0 else "down"
    rate_str = f"{est_rate:+.2f}%"
    action_text = ("关注是否符合你的分批止盈或暂停买入计划" if direction == "up"
                   else "关注是否符合你的分批买入或定投加仓计划")
    dir_cn = "涨幅" if direction == "up" else "跌幅"
    excess = abs(est_rate) - threshold
    title = f"{name} {rate_str}，已达{dir_cn}提醒阈值"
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
    body = "\n".join(body_lines)
    return title, body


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

    # 清理非当天的历史状态
    state = {k: v for k, v in state.items() if v.get("date") == today_str}

    alerts_triggered = 0

    for fund in funds:
        code = fund["fund_code"]
        name = fund["fund_name"]
        layer = fund.get("asset_layer", "")
        quote = quotes.get(code)

        if not quote or quote.get("est_rate") is None:
            print(f"  [-] {name} ({code}): 暂无盘中估值")
            continue

        est_rate = quote["est_rate"]
        est_nav = quote["est_nav"] or quote["nav"] or 0.0
        if layer == "债券层":
            threshold = BOND_ALERT_THRESHOLD
        elif is_us_qdii_fund(name, code):
            threshold = QDII_ALERT_THRESHOLD
        else:
            threshold = STOCK_ALERT_THRESHOLD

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

        # 触发推送
        title, body = build_alert_message(
            name,
            code,
            est_rate,
            threshold,
            est_nav,
            quote.get("gztime", now.strftime("%H:%M")),
            quote.get("quote_source", ""),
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

    save_state(state)
    print(f"[完成] 检测结束，共触发并发送 {alerts_triggered} 条提醒。")


if __name__ == "__main__":
    main()
