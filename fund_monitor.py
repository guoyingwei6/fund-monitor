"""
基金监控脚本 - 每日自动更新 Notion 净值与再平衡建议
数据来源: 天天基金（东方财富）公开接口
"""

import os
import sys
import re
import json
import time
import requests
from datetime import datetime, date, timezone, timedelta
from typing import Any

# 东八区时区
CST = timezone(timedelta(hours=8))

# ── 配置 ──────────────────────────────────────────────
NOTION_TOKEN = os.environ.get("NOTION_TOKEN", "")
NOTION_DATABASE_ID = "25bf49a100364b528fcf8c84077c338a"
PAGES_URL = os.environ.get("PAGES_URL", "https://guoyingwei6.github.io/fund-monitor/").strip()

# 再平衡触发阈值：实际配比偏离目标超过此值时触发建议
# 例如 0.05 = 5%（目标30%，实际>35%或<25%时触发）
REBALANCE_THRESHOLD = float(os.environ.get("REBALANCE_THRESHOLD", "0.05"))

# 是否跳过非 A 股交易日。GitHub Actions 仍按周一至周五唤醒脚本，
# 这里负责在法定节假日等非交易日直接退出。
SKIP_NON_TRADE_DAY = os.environ.get("SKIP_NON_TRADE_DAY", "true").lower() not in (
    "0", "false", "no", "off"
)

NOTION_HEADERS = {
    "Authorization": f"Bearer {NOTION_TOKEN}",
    "Notion-Version": "2022-06-28",
    "Content-Type": "application/json",
}

EASTMONEY_HEADERS = {
    "Referer": "http://fund.eastmoney.com/",
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36",
}

# ── 天天基金 API ───────────────────────────────────────

def safe_float(val: Any, default: float = 0.0) -> float:
    """安全转换为浮点数，处理空字符串、None 及格式异常。"""
    if val is None or val == "":
        return default
    try:
        return float(val)
    except (ValueError, TypeError):
        return default


def fetch_fund_nav(fund_code: str) -> dict | None:
    """
    获取基金最新确认净值（T+1，收盘后约18:00可用）
    返回: {nav, acc_nav, change_rate(%), nav_date}
    """
    url = "https://api.fund.eastmoney.com/f10/lsjz"
    params = {
        "fundCode": fund_code,
        "pageIndex": 1,
        "pageSize": 2,
        "startDate": "",
        "endDate": "",
        "callback": "jQuery",
    }
    try:
        resp = requests.get(url, params=params, headers=EASTMONEY_HEADERS, timeout=10)
        resp.raise_for_status()
        text = resp.text
        json_str = text[text.index("(") + 1 : text.rindex(")")]
        data = json.loads(json_str)
        records = data.get("Data", {}).get("LSJZList", [])
        if not records:
            return None
        latest = records[0]
        return {
            "nav": safe_float(latest.get("DWJZ")),
            "acc_nav": safe_float(latest.get("LJJZ")),
            "change_rate": safe_float(latest.get("JZZZL")),  # 百分比值，如 1.53
            "nav_date": latest.get("FSRQ", ""),
        }
    except Exception as e:
        print(f"  [警告] 获取 {fund_code} 净值失败: {e}")
        return None


def fetch_realtime_estimate(fund_code: str) -> dict | None:
    """
    获取盘中估算净值（交易日9:30-15:00有效，有一定误差）
    返回: {est_nav, est_change_rate(%), update_time}
    """
    url = f"http://fundgz.1234567.com.cn/js/{fund_code}.js"
    try:
        resp = requests.get(url, headers=EASTMONEY_HEADERS, timeout=10)
        resp.raise_for_status()
        text = resp.text
        json_str = text[text.index("(") + 1 : text.rindex(")")]
        data = json.loads(json_str)
        return {
            "est_nav": safe_float(data.get("gsz")),
            "est_change_rate": safe_float(data.get("gszzl")),
            "update_time": data.get("gztime", ""),
        }
    except Exception as e:
        print(f"  [警告] 获取 {fund_code} 实时估值失败: {e}")
        return None


# ── Notion 读写 ────────────────────────────────────────

def get_notion_funds() -> list:
    """读取 Notion 数据库中所有基金持仓"""
    url = f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}/query"
    resp = requests.post(url, headers=NOTION_HEADERS, json={}, timeout=15)
    resp.raise_for_status()
    data = resp.json()

    funds = []
    for page in data.get("results", []):
        props = page["properties"]

        def get_text(key):
            items = props.get(key, {}).get("rich_text", [])
            return items[0]["plain_text"] if items else ""

        def get_title(key):
            items = props.get(key, {}).get("title", [])
            return items[0]["plain_text"] if items else ""

        def get_number(key):
            return props.get(key, {}).get("number") or 0

        def get_select(key):
            return (props.get(key, {}).get("select") or {}).get("name", "")

        fund_code = get_text("基金代码").strip()
        fund_name = get_title("基金名称").strip()
        asset_layer = get_select("资产层")
        role = get_text("功能定位").strip()
        shares = get_number("持有份额")
        target_pct_raw = get_text("目标占比").strip()

        # 解析目标占比，支持 "30%"、"0.3"、"30"、"0%" 等格式
        target_pct = 0.0
        has_target = False
        if target_pct_raw:
            num = re.sub(r"[%\s]", "", target_pct_raw)
            try:
                val = float(num)
                target_pct = val / 100 if val > 1 else val
                has_target = True
            except ValueError:
                pass

        if not fund_name:
            continue

        funds.append({
            "page_id": page["id"],
            "fund_code": fund_code,
            "fund_name": fund_name,
            "asset_layer": asset_layer,
            "role": role,
            "shares": shares,
            "target_pct": target_pct,
            "has_target": has_target,
        })

    return funds


def export_pages_funds(funds: list[dict], output_path: str | None = None) -> str:
    """将 Notion 基金持仓导出为供 GitHub Pages 看板静态加载的 funds.json（仅公开代码、名称、资产层，不含敏感数据）。"""
    if output_path is None:
        base_dir = os.path.dirname(os.path.abspath(__file__))
        output_path = os.path.join(base_dir, "fund-alert-pages", "data", "funds.json")

    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    items = []
    for f in funds:
        code = str(f.get("fund_code", "")).strip()
        name = str(f.get("fund_name", "")).strip()
        layer = str(f.get("asset_layer", "")).strip()
        if not code or not name:
            continue
        if "shares" in f and float(f.get("shares") or 0) <= 0 and not f.get("has_target", False):
            continue

        is_us_qdii = (
            "QDII" in name
            or "纳斯达克" in name
            or "美股" in name
            or ("标普" in name and "红利" not in name and "A股" not in name)
        )
        if "债" in layer or "债" in name:
            up_pct = 0.5
            down_pct = 0.5
        elif is_us_qdii:
            up_pct = 2.0
            down_pct = 2.0
        else:
            up_pct = 1.5
            down_pct = 1.5

        items.append({
            "code": code,
            "name": name,
            "layer": layer,
            "upPct": up_pct,
            "downPct": down_pct,
            "enabled": True,
            "source": "notion",
        })

    payload = {
        "updated_at": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "source": "notion",
        "funds": items,
    }

    with open(output_path, "w", encoding="utf-8") as fp:
        json.dump(payload, fp, ensure_ascii=False, indent=2)

    print(f"[Pages 导出] 已成功导出 {len(items)} 只 Notion 持仓基金至 {output_path}")
    return output_path


def ensure_notion_schema() -> None:
    """Ensure optional dynamic-investing fields exist in the holdings database."""
    url = f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}"
    resp = requests.get(url, headers=NOTION_HEADERS, timeout=15)
    resp.raise_for_status()
    props = resp.json().get("properties", {})

    additions = {}
    if "估值信号" not in props:
        additions["估值信号"] = {
            "select": {
                "options": [
                    {"name": "低估", "color": "green"},
                    {"name": "正常", "color": "yellow"},
                    {"name": "高估", "color": "red"},
                    {"name": "暂无", "color": "gray"},
                ]
            }
        }
    if "定投建议" not in props:
        additions["定投建议"] = {
            "select": {
                "options": [
                    {"name": "暂停", "color": "red"},
                    {"name": "50%", "color": "orange"},
                    {"name": "100%", "color": "blue"},
                    {"name": "150%", "color": "green"},
                    {"name": "200%", "color": "purple"},
                ]
            }
        }

    if additions:
        patch = requests.patch(
            url,
            headers=NOTION_HEADERS,
            json={"properties": additions},
            timeout=15,
        )
        patch.raise_for_status()
        print(f"  [OK] 已补充 Notion 字段: {', '.join(additions)}")


def update_notion_fund(
    page_id: str,
    nav: float,
    change_rate: float,
    current_value: float,
    daily_pnl: float,
    suggestion: str,
    rebalance_amount: float,
    nav_date: str,
    target_pct: float = 0,
    total_value: float = 0,
    valuation_signal: str = "暂无",
    dca_suggestion: str = "100%",
) -> bool:
    """更新单只基金在 Notion 中的数据。

    「现有资产」和「今日盈亏」由 Notion 公式实时计算，脚本只使用
    current_value/daily_pnl 做组合比例和再平衡判断，不再写入这两个字段。
    """
    url = f"https://api.notion.com/v1/pages/{page_id}"
    now_str = f"{nav_date} {datetime.now(CST).strftime('%H:%M')}"

    # 今日涨跌幅: Notion percent 格式存储小数（0.0153 显示为 1.53%）
    change_rate_stored = change_rate / 100

    # 目标差值 = 再平衡偏差金额（负值=低配，正值=超配；多基金同桶时使用桶级分摊后的值）
    target_deviation = (
        round(rebalance_amount, 2)
        if rebalance_amount is not None
        else round(current_value - (target_pct * total_value), 2)
    )

    # 配置比例: Notion percent 格式存储小数（0.30 显示为 30%）
    allocation_ratio = (current_value / total_value) if total_value > 0 else 0

    props = {
        "当前净值": {"number": round(nav, 4)},
        "今日涨跌幅": {"number": change_rate_stored},
        "配置比例": {"number": round(allocation_ratio, 4)},
        "目标差值": {"number": target_deviation},
        "操作建议": {"select": {"name": suggestion}},
        "估值信号": {"select": {"name": valuation_signal}},
        "定投建议": {"select": {"name": dca_suggestion}},
        "更新时间": {"rich_text": [{"text": {"content": now_str}}]},
    }

    resp = requests.patch(url, headers=NOTION_HEADERS, json={"properties": props}, timeout=15)
    return resp.status_code == 200


# ── 指数估值 ───────────────────────────────────────────

def is_cn_trade_day(today: date | None = None) -> bool:
    """判断今天是否为 A 股交易日。交易日历获取失败时默认继续更新。"""
    today = today or datetime.now(CST).date()
    try:
        import akshare as ak
        cal_fn = getattr(ak, "calendar_trade_date_hist_sina", None) or getattr(
            ak, "tool_trade_date_hist_sina"
        )
        df = cal_fn()
        if df.empty or "trade_date" not in df.columns:
            print("  [警告] 交易日历为空，继续执行更新")
            return True

        trade_dates = set()
        for d in df["trade_date"]:
            if hasattr(d, "date"):
                trade_dates.add(d.date())
            else:
                trade_dates.add(datetime.fromisoformat(str(d).split()[0]).date())
        return today in trade_dates
    except Exception as e:
        print(f"  [警告] 获取交易日历失败，继续执行更新: {e}")
        return True

# 沪深300 参考阈值（历史数据）
HS300_PE_THRESHOLDS = {"low": 12, "high": 18}    # PE: <12 低估, >18 高估
HS300_PB_THRESHOLDS = {"low": 1.2, "high": 1.8}  # PB: <1.2 低估, >1.8 高估
# 中证A500 PE/PB 参考阈值（对标中证500，中小盘溢价更高）
A500_PE_THRESHOLDS = {"low": 20, "high": 35}
A500_PB_THRESHOLDS = {"low": 2.0, "high": 3.5}   # PB: <2.0 低估, >3.5 高估
# 股债利差阈值（沪深300盈利收益率 - 10年国债收益率，单位%）
# >5% 股票便宜，<2% 股票贵
SPREAD_THRESHOLDS = {"low": 2.0, "high": 5.0}

DEFAULT_STRATEGY_DESCRIPTION = "\n".join([
    "🎯 长期投资配置方案：",
    "⏳ 目标持有期：30年",
    "📈 预期年化：6-9%，进取目标10%",
    "⚖️ 配置比例：债券20%，股票80%",
    f"🔗 盘中估值看板：{PAGES_URL}",
])

# 趋势温度阈值：用于没有稳定 PE/PB 的海外指数。
TREND_MA_DAYS = 250
TREND_HOT_MA_RATIO = 1.15
TREND_COLD_MA_RATIO = 0.95
TREND_COLD_DRAWDOWN = -0.20

# 分位数阈值：股息率越高越便宜，债券收益率越高债券越便宜。
PERCENTILE_LOW = 0.30
PERCENTILE_HIGH = 0.70


def fetch_index_pe(index_name: str) -> float | None:
    """获取指数最新 PE(TTM)"""
    try:
        import akshare as ak
        df = ak.stock_index_pe_lg(symbol=index_name)
        if df.empty:
            return None
        latest = df.iloc[-1]
        for col in ["滚动市盈率", "等权滚动市盈率", "整体法市盈率"]:
            if col in df.columns:
                val = latest[col]
                if val and str(val) not in ("-", "nan", "None"):
                    return round(float(val), 2)
    except Exception as e:
        print(f"  [警告] 获取 {index_name} PE 失败: {e}")
    return None


def fetch_index_pb(index_name: str) -> float | None:
    """获取指数最新 PB（市净率）"""
    try:
        import akshare as ak
        df = ak.stock_index_pb_lg(symbol=index_name)
        if df.empty:
            return None
        latest = df.iloc[-1]
        for col in ["市净率", "等权市净率"]:
            if col in df.columns:
                val = latest[col]
                if val and str(val) not in ("-", "nan", "None"):
                    return round(float(val), 2)
    except Exception as e:
        print(f"  [警告] 获取 {index_name} PB 失败: {e}")
    return None


def _fetch_bond_zh_us_df(start_date: str):
    import akshare as ak
    bond_fn = getattr(ak, "bond_zh_us_yield_em", None) or getattr(
        ak, "bond_zh_us_rate"
    )
    return bond_fn(start_date=start_date)


def fetch_bond_yield() -> float | None:
    """获取10年期中国国债收益率（%）"""
    try:
        from datetime import timedelta
        start = (datetime.now(CST).date() - timedelta(days=30)).strftime("%Y%m%d")
        df = _fetch_bond_zh_us_df(start)
        if df.empty:
            return None
        df = df.sort_values("日期", ascending=False)
        for _, row in df.iterrows():
            val = row.get("中国国债收益率10年")
            if val and str(val) not in ("-", "nan", "None"):
                try:
                    return round(float(val), 4)
                except (ValueError, TypeError):
                    continue
    except Exception as e:
        print(f"  [警告] 获取国债收益率失败: {e}")
    return None


def percentile_rank(values: list[float], current: float) -> float | None:
    clean = [v for v in values if v is not None]
    if not clean:
        return None
    below_or_equal = sum(1 for v in clean if v <= current)
    return below_or_equal / len(clean)


def signal_from_score(score: int, valid: int) -> str:
    if valid == 0:
        return "暂无"
    if score > 0:
        return "低估"
    if score < 0:
        return "高估"
    return "正常"


def fetch_bond_yield_signal() -> str:
    """Use 10Y China government bond yield percentile as bond valuation."""
    try:
        from datetime import timedelta
        start = (datetime.now(CST).date() - timedelta(days=365 * 5)).strftime("%Y%m%d")
        df = _fetch_bond_zh_us_df(start)
        if df.empty:
            return "暂无"
        df = df.sort_values("日期")
        vals = []
        for val in df["中国国债收益率10年"]:
            if val and str(val) not in ("-", "nan", "None"):
                try:
                    vals.append(float(val))
                except (ValueError, TypeError):
                    continue
        if not vals:
            return "暂无"
        rank = percentile_rank(vals, vals[-1])
        if rank is None:
            return "暂无"
        if rank >= PERCENTILE_HIGH:
            return "低估"
        if rank <= PERCENTILE_LOW:
            return "高估"
        return "正常"
    except Exception as e:
        print(f"  [警告] 获取债券估值信号失败: {e}")
    return "暂无"


def trend_signal_from_close(closes: list[float]) -> str:
    """Use 250D moving average and 1Y drawdown as a trend temperature proxy."""
    clean = [float(v) for v in closes if v is not None and float(v) > 0]
    if len(clean) < TREND_MA_DAYS:
        return "暂无"

    recent = clean[-TREND_MA_DAYS:]
    close = recent[-1]
    ma = sum(recent) / len(recent)
    high = max(recent)
    ma_ratio = close / ma if ma else 1
    drawdown = close / high - 1 if high else 0

    if ma_ratio >= TREND_HOT_MA_RATIO and drawdown > -0.05:
        return "高估"
    if ma_ratio <= TREND_COLD_MA_RATIO or drawdown <= TREND_COLD_DRAWDOWN:
        return "低估"
    return "正常"


def fetch_nasdaq_trend_signal() -> str:
    """NASDAQ 100 temperature from daily price trend when PE is unavailable."""
    try:
        import akshare as ak
        us_fn = getattr(ak, "index_us_daily_sina", None) or getattr(
            ak, "index_us_stock_sina"
        )
        df = us_fn(symbol=".NDX")
        if df.empty or "close" not in df.columns:
            return "暂无"
        return trend_signal_from_close(df["close"].tolist())
    except Exception as e:
        print(f"  [警告] 获取纳指趋势信号失败: {e}")
    return "暂无"


def fetch_sp500_trend_signal() -> str:
    """S&P 500 temperature from daily price trend (.INX)."""
    try:
        import akshare as ak
        us_fn = getattr(ak, "index_us_daily_sina", None) or getattr(
            ak, "index_us_stock_sina"
        )
        df = us_fn(symbol=".INX")
        if df.empty or "close" not in df.columns:
            return "暂无"
        return trend_signal_from_close(df["close"].tolist())
    except Exception as e:
        print(f"  [警告] 获取标普500趋势信号失败: {e}")
    return "暂无"


def fetch_hsi_trend_signal() -> str:
    """Hang Seng Index temperature from daily price trend."""
    try:
        import akshare as ak
        hk_fn = getattr(ak, "index_hk_daily_sina", None) or getattr(
            ak, "stock_hk_index_daily_sina"
        )
        df = hk_fn(symbol="HSI")
        if df.empty or "close" not in df.columns:
            return "暂无"
        return trend_signal_from_close(df["close"].tolist())
    except Exception as e:
        print(f"  [警告] 获取恒生趋势信号失败: {e}")
    return "暂无"


def fetch_hsi_dividend_signal() -> str:
    """Hang Seng dividend yield percentile; higher yield implies cheaper valuation."""
    try:
        import akshare as ak
        df = ak.stock_hk_gxl_lg()
        if df.empty or "股息率" not in df.columns:
            return "暂无"
        vals = []
        for val in df["股息率"]:
            if val and str(val) not in ("-", "nan", "None"):
                try:
                    vals.append(float(val))
                except (ValueError, TypeError):
                    continue
        if not vals:
            return "暂无"
        rank = percentile_rank(vals, vals[-1])
        if rank is None:
            return "暂无"
        if rank >= PERCENTILE_HIGH:
            return "低估"
        if rank <= PERCENTILE_LOW:
            return "高估"
        return "正常"
    except Exception as e:
        print(f"  [警告] 获取恒生股息率信号失败: {e}")
    return "暂无"


def combine_signals(*signals: str) -> str:
    score = 0
    valid = 0
    for sig in signals:
        if sig == "暂无":
            continue
        valid += 1
        if sig == "低估":
            score += 1
        elif sig == "高估":
            score -= 1
    return signal_from_score(score, valid)


def _signal(val: float, low: float, high: float,
            low_label="🟢 低估", mid_label="🟡 正常", high_label="🔴 高估") -> str:
    if val <= low:
        return low_label
    elif val >= high:
        return high_label
    return mid_label


def market_overall_signal(pe: float | None, pb: float | None, spread: float | None) -> str:
    """综合 PE、PB、股债利差给出市场操作建议（基于沪深300）"""
    score = 0
    valid = 0
    if pe is not None:
        valid += 1
        if pe <= HS300_PE_THRESHOLDS["low"]:
            score += 1
        elif pe >= HS300_PE_THRESHOLDS["high"]:
            score -= 1
    if pb is not None:
        valid += 1
        if pb <= HS300_PB_THRESHOLDS["low"]:
            score += 1
        elif pb >= HS300_PB_THRESHOLDS["high"]:
            score -= 1
    if spread is not None:
        valid += 1
        if spread >= SPREAD_THRESHOLDS["high"]:
            score += 1
        elif spread <= SPREAD_THRESHOLDS["low"]:
            score -= 1
    if valid == 0:
        return "💡 综合建议：数据不足，暂无建议"
    if score >= 2:
        return "💡 综合建议：🟢 多项低估，适合加大股票配置"
    elif score == 1:
        return "💡 综合建议：🟢 偏低估，可适当增加股票"
    elif score == 0:
        return "💡 综合建议：🟡 估值正常，维持当前配置"
    elif score == -1:
        return "💡 综合建议：🔴 偏高估，适当降低股票配置"
    else:
        return "💡 综合建议：🔴 多项高估，建议减少股票增持债券"


def valuation_signal(pe: float | None, pb: float | None, pe_thresholds: dict, pb_thresholds: dict) -> str:
    """Return a compact valuation label from PE/PB signals."""
    score = 0
    valid = 0
    if pe is not None:
        valid += 1
        if pe <= pe_thresholds["low"]:
            score += 1
        elif pe >= pe_thresholds["high"]:
            score -= 1
    if pb is not None:
        valid += 1
        if pb <= pb_thresholds["low"]:
            score += 1
        elif pb >= pb_thresholds["high"]:
            score -= 1

    if valid == 0:
        return "暂无"
    if score > 0:
        return "低估"
    if score < 0:
        return "高估"
    return "正常"


def fund_valuation_signal(
    fund: dict,
    hs300_pe,
    hs300_pb,
    a500_pe,
    a500_pb,
    bond_signal: str = "暂无",
    hsi_signal: str = "暂无",
    nasdaq_signal: str = "暂无",
    sp500_signal: str = "暂无",
) -> str:
    """Map each holding to the closest available valuation signal."""
    name = fund.get("fund_name", "")
    layer = fund.get("asset_layer", "")

    if layer == "债券层":
        return bond_signal
    if "港股" in name or "恒生" in name:
        return hsi_signal
    if "中证A500" in name or "A500" in name:
        return valuation_signal(a500_pe, a500_pb, A500_PE_THRESHOLDS, A500_PB_THRESHOLDS)
    if "沪深300" in name or "沪深 300" in name or "红利" in name:
        return valuation_signal(hs300_pe, hs300_pb, HS300_PE_THRESHOLDS, HS300_PB_THRESHOLDS)
    if "标普" in name or "S&P" in name.upper():
        return sp500_signal if sp500_signal != "暂无" else nasdaq_signal
    if "纳斯达克" in name or "纳指" in name or "NASDAQ" in name.upper():
        return nasdaq_signal
    return "暂无"


def dca_suggestion(valuation: str, deviation: float, target_pct: float, suggestion: str = "持有") -> str:
    """Suggest this period's contribution as a percentage of the base plan."""
    if target_pct == 0:
        return "暂停"

    if suggestion == "建议卖出":
        return "暂停"

    underweight = deviation <= -REBALANCE_THRESHOLD
    overweight = deviation >= REBALANCE_THRESHOLD

    if valuation == "低估":
        if underweight:
            return "200%"
        if overweight:
            return "100%"
        return "150%"
    if valuation == "高估":
        if underweight:
            return "50%"
        return "暂停" if overweight else "50%"
    if valuation == "正常":
        if underweight:
            return "150%"
        if overweight:
            return "50%"
        return "100%"

    # No direct valuation source: use allocation drift only.
    if underweight:
        return "150%"
    if overweight:
        return "50%"
    return "100%"


def apply_dca_suggestions(
    funds: list,
    hs300_pe,
    hs300_pb,
    a500_pe,
    a500_pb,
    bond_signal: str = "暂无",
    hsi_signal: str = "暂无",
    nasdaq_signal: str = "暂无",
    sp500_signal: str = "暂无",
) -> list:
    for fund in funds:
        signal = fund_valuation_signal(
            fund,
            hs300_pe,
            hs300_pb,
            a500_pe,
            a500_pb,
            bond_signal=bond_signal,
            hsi_signal=hsi_signal,
            nasdaq_signal=nasdaq_signal,
            sp500_signal=sp500_signal,
        )
        fund["valuation_signal"] = signal
        fund["dca_suggestion"] = dca_suggestion(
            signal,
            fund.get("deviation", 0),
            fund.get("target_pct", 0),
            fund.get("suggestion", "持有"),
        )
    return funds


def block_plain_text(block: dict) -> str:
    block_type = block.get("type", "")
    payload = block.get(block_type, {})
    if not isinstance(payload, dict):
        return ""
    title = payload.get("title")
    if isinstance(title, str):
        return title
    rich_text = payload.get("rich_text") or title or []
    return "".join(part.get("plain_text", "") for part in rich_text if isinstance(part, dict))


def sync_parent_page_strategy_callout(content: str) -> None:
    """Mirror the database description into the parent page body when authorized."""
    try:
        db_resp = requests.get(
            f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}",
            headers=NOTION_HEADERS,
            timeout=10,
        )
        db_resp.raise_for_status()
        parent = db_resp.json().get("parent", {})
        parent_id = parent.get("block_id") or parent.get("page_id")
        if not parent_id:
            return

        children_resp = requests.get(
            f"https://api.notion.com/v1/blocks/{parent_id}/children?page_size=100",
            headers=NOTION_HEADERS,
            timeout=10,
        )
        if children_resp.status_code == 404:
            print("  [提示] 父页面未授权，跳过页面正文同步")
            return
        children_resp.raise_for_status()
        children = children_resp.json().get("results", [])

        existing_block = None
        marker_block = None
        existing_embed_block = None
        holdings_block_id = None
        for block in children:
            if block.get("type") == "embed":
                embed_url = block.get("embed", {}).get("url", "")
                if PAGES_URL in embed_url or "fund-monitor" in embed_url:
                    existing_embed_block = block
            text = block_plain_text(block)
            if block.get("type") == "child_database" and text == "基金持仓":
                holdings_block_id = block["id"]
            if block.get("type") in ("paragraph", "callout"):
                if "<!-- MARKET_CALLOUT -->" in text and marker_block is None:
                    marker_block = block
                elif existing_block is None and ("🎯 长期投资配置方案" in text or "📊 市场温度" in text):
                    existing_block = block
        if marker_block is not None:
            existing_block = marker_block

        rich_text = [{"type": "text", "text": {"content": content[:1900]}}]
        target_anchor_id = None
        if existing_block:
            target_anchor_id = existing_block["id"]
            block_type = existing_block["type"]
            block_payload = existing_block.get(block_type, {})
            if block_type == "paragraph" and block_payload.get("icon"):
                replace_payload = {
                    "children": [{
                        "object": "block",
                        "type": "paragraph",
                        "paragraph": {"rich_text": rich_text},
                    }],
                    "after": existing_block["id"],
                }
                resp = requests.patch(
                    f"https://api.notion.com/v1/blocks/{parent_id}/children",
                    headers=NOTION_HEADERS,
                    json=replace_payload,
                    timeout=10,
                )
                resp.raise_for_status()
                archive_resp = requests.patch(
                    f"https://api.notion.com/v1/blocks/{existing_block['id']}",
                    headers=NOTION_HEADERS,
                    json={"archived": True},
                    timeout=10,
                )
                archive_resp.raise_for_status()
                created = resp.json().get("results", [])
                if created:
                    target_anchor_id = created[0].get("id", target_anchor_id)
                print("  [OK] 页面正文策略说明已替换为无图标段落")
            else:
                update_payload = {block_type: {"rich_text": rich_text}}
                resp = requests.patch(
                    f"https://api.notion.com/v1/blocks/{existing_block['id']}",
                    headers=NOTION_HEADERS,
                    json=update_payload,
                    timeout=10,
                )
                resp.raise_for_status()
                print("  [OK] 页面正文策略说明已更新")
        else:
            append_payload = {
                "children": [{
                    "object": "block",
                    "type": "paragraph",
                    "paragraph": {"rich_text": rich_text},
                }]
            }
            if holdings_block_id:
                append_payload["after"] = holdings_block_id

            resp = requests.patch(
                f"https://api.notion.com/v1/blocks/{parent_id}/children",
                headers=NOTION_HEADERS,
                json=append_payload,
                timeout=10,
            )
            resp.raise_for_status()
            created = resp.json().get("results", [])
            if created:
                target_anchor_id = created[0].get("id")
            print("  [OK] 页面正文策略说明已创建")

        # 确保存在盘中看板的 Embed Block（支持 Notion 内部直接预览与交互）
        if PAGES_URL and not existing_embed_block:
            embed_payload = {
                "children": [{
                    "object": "block",
                    "type": "embed",
                    "embed": {
                        "url": PAGES_URL,
                        "caption": [{"type": "text", "text": {"content": "📊 盘中实时估值看板（支持 Notion 内部实时交互与预览）"}}]
                    }
                }]
            }
            if target_anchor_id:
                embed_payload["after"] = target_anchor_id
            elif holdings_block_id:
                embed_payload["after"] = holdings_block_id

            resp = requests.patch(
                f"https://api.notion.com/v1/blocks/{parent_id}/children",
                headers=NOTION_HEADERS,
                json=embed_payload,
                timeout=10,
            )
            resp.raise_for_status()
            print("  [OK] 页面正文已嵌入盘中估值看板 Embed Block（支持 Notion 实时预览）")
        elif existing_embed_block:
            print("  [OK] 页面正文盘中估值看板 Embed Block 已存在")
    except Exception as e:
        print(f"  [警告] 同步页面正文策略说明与 Embed 看板失败: {e}")


def update_market_callout(
    hs300_pe,
    hs300_pb,
    a500_pe,
    a500_pb,
    bond_yield,
    bond_signal="暂无",
    a500_signal="暂无",
    hsi_dividend_signal="暂无",
    hsi_trend_signal="暂无",
    hsi_signal="暂无",
    nasdaq_signal="暂无",
):
    """将市场温度追加到数据库描述区（标题下方，表格上方）"""
    today = datetime.now(CST).date().strftime("%Y-%m-%d")

    market_lines = []
    asset_lines = []
    # PE 行：两个指数放一行，各自带阈值
    pe_parts = []
    if hs300_pe:
        pe_parts.append(f"沪深300 {hs300_pe} {_signal(hs300_pe, HS300_PE_THRESHOLDS['low'], HS300_PE_THRESHOLDS['high'])}")
    if a500_pe:
        pe_parts.append(f"中证A500参考(中证500) {a500_pe} {_signal(a500_pe, A500_PE_THRESHOLDS['low'], A500_PE_THRESHOLDS['high'])}")
    if pe_parts:
        market_lines.append("💹 市盈率PE：" + " | ".join(pe_parts))
    # PB 行：两个指数放一行，各自带阈值
    pb_parts = []
    if hs300_pb:
        pb_parts.append(f"沪深300 {hs300_pb} {_signal(hs300_pb, HS300_PB_THRESHOLDS['low'], HS300_PB_THRESHOLDS['high'])}")
    if a500_pb:
        pb_parts.append(f"中证A500参考(中证500) {a500_pb} {_signal(a500_pb, A500_PB_THRESHOLDS['low'], A500_PB_THRESHOLDS['high'])}")
    if pb_parts:
        market_lines.append("🏛 市净率PB：" + " | ".join(pb_parts))
    # 股债利差
    spread = None
    if hs300_pe and bond_yield:
        spread = round((1 / hs300_pe) * 100 - bond_yield, 2)
        sig = _signal(spread, SPREAD_THRESHOLDS["low"], SPREAD_THRESHOLDS["high"],
                      low_label="🔴 股票偏贵", mid_label="🟡 正常", high_label="🟢 股票便宜")
        market_lines.append(f"📉 股债利差：{spread}%  {sig}")
    # 综合建议
    market_lines.append(market_overall_signal(hs300_pe, hs300_pb, spread))

    asset_lines.append(f"🏦 债券温度：10年国债收益率分位 {bond_signal}")
    asset_lines.append(f"🇭🇰 港股温度：恒生股息率 {hsi_dividend_signal} | 250日线 {hsi_trend_signal} | 综合 {hsi_signal}")
    asset_lines.append(f"🇨🇳 中证温度：中证500 PE/PB参考 {a500_signal}")
    asset_lines.append(f"🇺🇸 纳指温度：250日线/回撤 {nasdaq_signal}")

    market_text = "\n".join(market_lines) if market_lines else "估值数据暂时不可用"
    asset_text = "\n".join(asset_lines)
    market_line = f"———————————————————————————\n📊 市场温度 {today}：\n{market_text}\n———————————————————————————\n{asset_text}"

    # 读取现有描述，去掉上次写的市场温度行，保留其余内容
    db_resp = requests.get(
        f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}",
        headers=NOTION_HEADERS, timeout=10
    )
    existing_desc = ""
    if db_resp.status_code == 200:
        existing_desc = "".join(
            b.get("plain_text", "") for b in db_resp.json().get("description", [])
        )

    skip_keywords = ("📊 市场温度", "市场温度", "🏦 沪深300", "📈 中证A500", "📈 中证500",
                     "📉 股债利差", "股债利差", "💡 综合建议", "综合建议",
                     "🏦 债券温度", "债券温度", "🇭🇰 港股温度", "港股温度",
                     "🇨🇳 中证A500温度", "🇨🇳 中证温度", "中证A500温度", "中证温度",
                     "🇺🇸 纳指温度", "纳指温度",
                     "沪深300 PE", "中证A500 PE", "———", "市盈率PE", "市净率PB",
                     "💹 市盈率PE", "🏛 市净率PB")
    strategy_lines = [
        l for l in existing_desc.splitlines()
        if not any(l.startswith(k) for k in skip_keywords)
    ]
    strategy_text = "\n".join(strategy_lines).strip()
    if not strategy_text or "长期投资配置方案" not in strategy_text:
        strategy_text = DEFAULT_STRATEGY_DESCRIPTION
    market_marker = "<!-- MARKET_CALLOUT -->"
    if market_marker in existing_desc:
        prefix, _ = existing_desc.split(market_marker, 1)
        strategy_text = prefix.rstrip().replace("债券40%，股票60%", "债券20%，股票80%")
        if PAGES_URL and "盘中估值看板" not in strategy_text and PAGES_URL not in strategy_text:
            strategy_text = f"{strategy_text}\n🔗 盘中估值看板：{PAGES_URL}".strip()
        new_desc = f"{strategy_text}\n{market_marker}\n{market_line}"
    else:
        strategy_text = strategy_text.replace("债券40%，股票60%", "债券20%，股票80%")
        if PAGES_URL and "盘中估值看板" not in strategy_text and PAGES_URL not in strategy_text:
            strategy_text = f"{strategy_text}\n🔗 盘中估值看板：{PAGES_URL}".strip()
        new_desc = f"{strategy_text}\n{market_marker}\n{market_line}" if strategy_text else f"{market_marker}\n{market_line}"

    resp = requests.patch(
        f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}",
        headers=NOTION_HEADERS,
        json={"description": [{"type": "text", "text": {"content": new_desc}}]},
        timeout=10,
    )
    status = "OK" if resp.status_code == 200 else f"FAIL({resp.status_code})"
    print(f"  [{status}] 市场温度已写入描述区")
    print(f"       {market_line}")
    if resp.status_code == 200:
        sync_parent_page_strategy_callout(new_desc)


# ── 再平衡逻辑 ─────────────────────────────────────────

def calculate_rebalancing(funds: list, total_value: float) -> list:
    """
    计算每只基金的再平衡建议。

    支持三种口径：
      1. 同一「功能定位」多基金合并桶（如存量限购 + 增量新通道同属「美股科技」且目标占比之和 > 0）：
         按合计市值统一考核 ±REBALANCE_THRESHOLD 偏离，避免存量冻结基金误报或重复计算。
      2. 独立基金且显式填写目标占比为 0%（如「卫星清退」旧基）：
         按只出不进纳管，超阈值标记「建议卖出」并给出全部市值。
      3. 独立常规基金 / 未填写目标占比：
         与原有口径一致（未填为「待确认」，常规按 |实际占比 - 目标占比| > 阈值判断）。
    """
    excluded_bucket_roles = {"卫星清退", "待清退", "观察"}
    role_groups: dict[str, list[int]] = {}
    for idx, fund in enumerate(funds):
        role = (fund.get("role") or "").strip()
        if role and role not in excluded_bucket_roles:
            role_groups.setdefault(role, []).append(idx)

    shared_buckets: dict[int, tuple[list[int], float]] = {}
    for role, indices in role_groups.items():
        if len(indices) >= 2:
            group_target_pct = sum(funds[i].get("target_pct", 0) for i in indices)
            if group_target_pct > 0:
                for i in indices:
                    shared_buckets[i] = (indices, group_target_pct)

    result = []
    for idx, fund in enumerate(funds):
        current_value = fund.get("current_value", 0)
        target_pct = fund.get("target_pct", 0)
        has_target = fund.get("has_target", bool(target_pct > 0))
        current_pct = current_value / total_value if total_value > 0 else 0

        if idx in shared_buckets:
            indices, group_target_pct = shared_buckets[idx]
            group_value = sum(funds[i].get("current_value", 0) for i in indices)
            group_pct = group_value / total_value if total_value > 0 else 0
            group_deviation = group_pct - group_target_pct
            group_diff_amount = group_value - (group_target_pct * total_value)

            if target_pct == 0:
                if group_deviation > REBALANCE_THRESHOLD and group_value > 0 and current_value > 0:
                    share = current_value / group_value
                    suggestion = "建议卖出"
                    rebalance_amount = group_diff_amount * share
                    deviation = group_deviation
                else:
                    suggestion = "持有"
                    rebalance_amount = 0.0
                    deviation = 0.0
            else:
                weight = target_pct / group_target_pct
                rebalance_amount = group_diff_amount * weight
                deviation = group_deviation
                if abs(group_deviation) <= REBALANCE_THRESHOLD:
                    suggestion = "持有"
                elif group_deviation > REBALANCE_THRESHOLD:
                    suggestion = "建议卖出" if current_value > 0 else "持有"
                else:
                    suggestion = "建议买入"
        elif not has_target:
            deviation = current_pct - target_pct
            suggestion = "待确认"
            rebalance_amount = 0
        elif target_pct == 0:
            deviation = current_pct
            rebalance_amount = current_value
            role = (fund.get("role") or "").strip()
            if role in {"卫星清退", "待清退"}:
                suggestion = "建议卖出" if current_value > 0 else "持有"
            else:
                suggestion = "建议卖出" if current_pct > REBALANCE_THRESHOLD else "持有"
        else:
            deviation = current_pct - target_pct  # 正值=超配，负值=低配
            rebalance_amount = deviation * total_value
            if abs(deviation) <= REBALANCE_THRESHOLD:
                suggestion = "持有"
            elif deviation > 0:
                suggestion = "建议卖出"
            else:
                suggestion = "建议买入"

        result.append({
            **fund,
            "current_pct": current_pct,
            "deviation": deviation,
            "suggestion": suggestion,
            "rebalance_amount": rebalance_amount,
        })

    return result


def print_summary(funds: list, total_value: float, total_daily_pnl: float):
    """打印汇总报告"""
    print("\n" + "=" * 68)
    print(f"  基金组合日报  {datetime.now(CST).date()}  {datetime.now(CST).strftime('%H:%M')}")
    print("=" * 68)
    print(f"  总市值:   ¥{total_value:>12,.2f}")
    sign = "+" if total_daily_pnl >= 0 else "-"
    print(f"  今日盈亏: {sign}¥{abs(total_daily_pnl):>11,.2f}")
    print("-" * 68)
    print(f"  {'基金名称':<14} {'净值':>7} {'今日涨跌':>9} {'市值':>11} {'实配':>6} {'目标':>6} {'估值':>4} {'定投':>5}  建议")
    print("-" * 68)

    need_rebalance = False
    for f in funds:
        cr = f.get("change_rate", 0)
        arrow = "+" if cr >= 0 else "-"
        pct_str = f"{arrow}{abs(cr):.2f}%"
        suggestion = f.get("suggestion", "")
        if suggestion in ("建议买入", "建议卖出"):
            need_rebalance = True
            amt = f.get("rebalance_amount", 0)
            sug_str = f"{suggestion} ¥{abs(amt):,.0f}"
        else:
            sug_str = suggestion

        print(
            f"  {f['fund_name'][:13]:<14}"
            f"{f.get('nav', 0):>7.4f}"
            f"{pct_str:>10}"
            f"  ¥{f.get('current_value', 0):>9,.0f}"
            f"  {f.get('current_pct', 0)*100:>5.1f}%"
            f"  {f.get('target_pct', 0)*100:>5.1f}%"
            f"  {f.get('valuation_signal', '暂无'):>4}"
            f"  {f.get('dca_suggestion', '100%'):>5}"
            f"  {sug_str}"
        )

    print("=" * 68)
    if need_rebalance:
        print("  [!] 存在再平衡需求，请查看 Notion 操作建议列")
    else:
        print("  [OK] 配置比例正常，无需调仓")
    print()


# ── 主流程 ─────────────────────────────────────────────

def main():
    if not NOTION_TOKEN:
        print("错误: 请设置环境变量 NOTION_TOKEN")
        return

    ensure_notion_schema()

    if "--export-funds" in sys.argv:
        print("正在导出 Notion 持仓至 Pages 数据文件...")
        try:
            funds = get_notion_funds()
            if funds:
                export_pages_funds(funds)
        except Exception as e:
            print(f"  [错误] 导出失败: {e}")
        return

    if "--sync-page" in sys.argv or "--sync-strategy" in sys.argv:
        print("正在同步 Notion 页面策略说明与盘中看板 Embed 预览块...")
        try:
            funds = get_notion_funds()
            if funds:
                export_pages_funds(funds)
        except Exception as e:
            print(f"  [警告] 导出 Pages 基金数据失败: {e}")
        db_resp = requests.get(
            f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}",
            headers=NOTION_HEADERS,
            timeout=10,
        )
        existing_desc = ""
        if db_resp.status_code == 200:
            existing_desc = "".join(
                b.get("plain_text", "") for b in db_resp.json().get("description", [])
            )
        desc = existing_desc if existing_desc.strip() else DEFAULT_STRATEGY_DESCRIPTION
        if PAGES_URL and "盘中估值看板" not in desc and PAGES_URL not in desc:
            if "<!-- MARKET_CALLOUT -->" in desc:
                parts = desc.split("<!-- MARKET_CALLOUT -->", 1)
                desc = f"{parts[0].rstrip()}\n🔗 盘中估值看板：{PAGES_URL}\n<!-- MARKET_CALLOUT -->{parts[1]}"
            else:
                desc = f"{desc.rstrip()}\n🔗 盘中估值看板：{PAGES_URL}"
            try:
                requests.patch(
                    f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}",
                    headers=NOTION_HEADERS,
                    json={"description": [{"type": "text", "text": {"content": desc}}]},
                    timeout=10,
                )
            except Exception:
                pass
        sync_parent_page_strategy_callout(desc)
        return

    today = datetime.now(CST).date()
    if SKIP_NON_TRADE_DAY and not is_cn_trade_day(today):
        print(f"[{datetime.now(CST).strftime('%Y-%m-%d %H:%M:%S')}] {today} 不是 A 股交易日，跳过净值更新")
        if os.environ.get("GITHUB_EVENT_NAME") == "workflow_dispatch":
            print("  [提示] 手动触发执行，继续同步页面策略说明与看板 Embed 块...")
            try:
                funds = get_notion_funds()
                if funds:
                    export_pages_funds(funds)
            except Exception as e:
                print(f"  [警告] 导出 Pages 基金数据失败: {e}")
            try:
                db_resp = requests.get(
                    f"https://api.notion.com/v1/databases/{NOTION_DATABASE_ID}",
                    headers=NOTION_HEADERS,
                    timeout=10,
                )
                existing_desc = ""
                if db_resp.status_code == 200:
                    existing_desc = "".join(
                        b.get("plain_text", "") for b in db_resp.json().get("description", [])
                    )
                desc = existing_desc if existing_desc.strip() else DEFAULT_STRATEGY_DESCRIPTION
                sync_parent_page_strategy_callout(desc)
            except Exception as e:
                print(f"  [警告] 手动同步页面失败: {e}")
        return

    print(f"[{datetime.now(CST).strftime('%Y-%m-%d %H:%M:%S')}] 开始更新基金净值...")

    # 1. 读取 Notion 持仓
    funds = get_notion_funds()
    if not funds:
        print("Notion 中未找到基金数据，请检查数据库 ID 和权限")
        return
    print(f"读取到 {len(funds)} 只基金")

    try:
        export_pages_funds(funds)
    except Exception as e:
        print(f"  [警告] 导出 Pages 基金数据失败: {e}")

    # 2. 逐一获取净值
    for fund in funds:
        code = fund["fund_code"]
        if not code:
            print(f"  跳过: {fund['fund_name']}（无基金代码）")
            continue

        nav_data = fetch_fund_nav(code)
        time.sleep(0.5)  # 避免请求过快

        if nav_data:
            fund.update(nav_data)
            fund["current_value"] = nav_data["nav"] * fund["shares"]
            fund["daily_pnl"] = fund["current_value"] * nav_data["change_rate"] / 100
        else:
            fund.setdefault("nav", 0)
            fund.setdefault("acc_nav", 0)
            fund.setdefault("change_rate", 0)
            fund.setdefault("nav_date", str(datetime.now(CST).date()))
            fund["current_value"] = 0
            fund["daily_pnl"] = 0.0
            print(f"  净值获取失败: {fund['fund_name']} ({code})")

    total_value = sum(f["current_value"] for f in funds)
    total_daily_pnl = sum(f["daily_pnl"] for f in funds)

    # 3. 计算再平衡建议
    funds = calculate_rebalancing(funds, total_value)

    # 4. 获取指数估值，生成每只基金的定投建议
    print("正在获取指数估值...")
    hs300_pe = fetch_index_pe("沪深300")
    hs300_pb = fetch_index_pb("沪深300")
    a500_pe = fetch_index_pe("中证500")     # 中证A500 暂用中证500 PE/PB 作参考
    a500_pb = fetch_index_pb("中证500")
    a500_signal = valuation_signal(a500_pe, a500_pb, A500_PE_THRESHOLDS, A500_PB_THRESHOLDS)
    bond_yield = fetch_bond_yield()
    bond_signal = fetch_bond_yield_signal()
    hsi_dividend_signal = fetch_hsi_dividend_signal()
    hsi_trend_signal = fetch_hsi_trend_signal()
    hsi_signal = combine_signals(hsi_dividend_signal, hsi_trend_signal)
    nasdaq_signal = fetch_nasdaq_trend_signal()
    has_sp500 = any(
        "标普" in f.get("fund_name", "") or "S&P" in f.get("fund_name", "").upper()
        for f in funds
    )
    sp500_signal = fetch_sp500_trend_signal() if has_sp500 else "暂无"
    funds = apply_dca_suggestions(
        funds,
        hs300_pe,
        hs300_pb,
        a500_pe,
        a500_pb,
        bond_signal=bond_signal,
        hsi_signal=hsi_signal,
        nasdaq_signal=nasdaq_signal,
        sp500_signal=sp500_signal,
    )

    # 5. 更新 Notion
    print("正在更新 Notion...")
    for fund in funds:
        if fund.get("nav", 0) == 0 and fund.get("fund_code"):
            continue
        success = update_notion_fund(
            page_id=fund["page_id"],
            nav=fund["nav"],
            change_rate=fund["change_rate"],
            current_value=fund["current_value"],
            daily_pnl=fund["daily_pnl"],
            suggestion=fund["suggestion"],
            rebalance_amount=fund["rebalance_amount"],
            nav_date=fund.get("nav_date", str(datetime.now(CST).date())),
            target_pct=fund.get("target_pct", 0),
            total_value=total_value,
            valuation_signal=fund.get("valuation_signal", "暂无"),
            dca_suggestion=fund.get("dca_suggestion", "100%"),
        )
        status = "OK" if success else "FAIL"
        print(f"  [{status}] {fund['fund_name']} ({fund['fund_code']})")
        time.sleep(0.3)

    # 6. 更新市场温度 callout
    update_market_callout(
        hs300_pe,
        hs300_pb,
        a500_pe,
        a500_pb,
        bond_yield,
        bond_signal=bond_signal,
        a500_signal=a500_signal,
        hsi_dividend_signal=hsi_dividend_signal,
        hsi_trend_signal=hsi_trend_signal,
        hsi_signal=hsi_signal,
        nasdaq_signal=nasdaq_signal,
    )

    # 7. 打印汇总
    print_summary(funds, total_value, total_daily_pnl)


if __name__ == "__main__":
    main()
