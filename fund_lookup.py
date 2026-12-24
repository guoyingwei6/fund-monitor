"""
公开免 Key 基金行情、费率、限购状态与选基查询 CLI。

供 Antigravity / Codex / Grok Bot（Mac 本地执行通道）及手动复盘直接调用。
数据源全部为公开免费接口，无需 API Key。
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from typing import Any

import requests

EASTMONEY_HEADERS = {
    "Referer": "https://fund.eastmoney.com/",
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
}


def _parse_percent(val: Any) -> float | None:
    if val is None:
        return None
    s = str(val).strip().replace("%", "")
    if not s or s in ("--", "-", "nan", "None", "null"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _parse_float(val: Any) -> float | None:
    if val is None:
        return None
    s = str(val).strip()
    if not s or s in ("--", "-", "nan", "None", "null"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def parse_tencent_fund_quote(text: str) -> dict[str, dict[str, Any]]:
    """解析腾讯极简基金行情返回文本（免 Referer，如 v_jj016452="..."）。"""
    quotes: dict[str, dict[str, Any]] = {}
    pattern = re.compile(r'v_jj(\d{6})="([^"]*)";')
    for match in pattern.finditer(text):
        code = match.group(1)
        parts = match.group(2).split("~")
        if len(parts) < 9:
            continue
        est_nav = _parse_float(parts[2])
        if est_nav == 0:
            est_nav = None
        nav = _parse_float(parts[5])
        change_rate = _parse_float(parts[7])
        nav_date = parts[8].strip()
        quotes[code] = {
            "code": code,
            "name": parts[1].strip(),
            "nav": nav,
            "nav_date": nav_date,
            "change_rate": change_rate,
            "est_nav": est_nav,
            "est_rate": None,
            "gztime": "",
            "source": "tencent",
        }
    return quotes


def fetch_tencent_quotes(codes: list[str]) -> dict[str, dict[str, Any]]:
    """通过腾讯免 Referer 接口批量拉取基金确认净值与涨跌幅。"""
    clean_codes = [c.strip() for c in codes if c.strip()]
    if not clean_codes:
        return {}
    q_param = ",".join(f"jj{c}" for c in clean_codes)
    url = f"https://qt.gtimg.cn/q={q_param}"
    resp = requests.get(url, timeout=10)
    resp.raise_for_status()
    resp.encoding = "gbk"
    return parse_tencent_fund_quote(resp.text)


def parse_sina_intraday_quote(text: str) -> dict[str, dict[str, Any]]:
    """解析新浪财经场外基金盘中实时估值返回文本（如 var hq_str_fu_018463="..."）。"""
    quotes: dict[str, dict[str, Any]] = {}
    pattern = re.compile(r'var hq_str_fu_(\d{6})="([^"]*)";')
    for match in pattern.finditer(text):
        code = match.group(1)
        raw_val = match.group(2).strip()
        if not raw_val:
            continue
        parts = raw_val.split(",")
        if len(parts) < 8:
            continue
        est_nav = _parse_float(parts[2])
        nav = _parse_float(parts[3])
        est_rate = _parse_float(parts[6])
        date_str = parts[7].strip()
        time_str = parts[1].strip()
        gztime = f"{date_str} {time_str}".strip() if (date_str or time_str) else ""
        quotes[code] = {
            "code": code,
            "name": parts[0].strip(),
            "nav": nav,
            "nav_date": date_str,
            "est_nav": est_nav,
            "est_rate": est_rate,
            "gztime": gztime,
            "source": "sina",
        }
    return quotes


def fetch_sina_intraday_quotes(codes: list[str]) -> dict[str, dict[str, Any]]:
    """通过新浪财经接口批量拉取场外基金盘中实时估值（补齐东财停供的 GSZ/GSZZL）。"""
    clean_codes = [c.strip() for c in codes if c.strip()]
    if not clean_codes:
        return {}
    list_param = ",".join(f"fu_{c}" for c in clean_codes)
    url = f"https://hq.sinajs.cn/list={list_param}"
    headers = {
        "Referer": "https://finance.sina.com.cn",
        "User-Agent": (
            "Mozilla/5.0 (iPhone; CPU iPhone OS 16_0 like Mac OS X) "
            "AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148"
        ),
    }
    resp = requests.get(url, headers=headers, timeout=10)
    resp.raise_for_status()
    resp.encoding = "gbk"
    return parse_sina_intraday_quote(resp.text)


def fetch_quotes(codes: list[str]) -> dict[str, dict[str, Any]]:
    """批量拉取确认净值与盘中估值（东财主源 + 腾讯净值兜底 + 新浪盘中估值补齐）。"""
    clean_codes = [c.strip() for c in codes if c.strip()]
    if not clean_codes:
        return {}

    quotes: dict[str, dict[str, Any]] = {}
    try:
        url = "https://fundmobapi.eastmoney.com/FundMNewApi/FundMNFInfo"
        params = {
            "Fcodes": ",".join(clean_codes),
            "pageIndex": "1",
            "pageSize": str(len(clean_codes)),
            "plat": "Iphone",
            "product": "EFund",
            "version": "6.2.8",
            "deviceid": "fund-lookup",
        }
        resp = requests.get(url, params=params, headers=EASTMONEY_HEADERS, timeout=10)
        resp.raise_for_status()
        payload = resp.json()
        for item in payload.get("Datas") or []:
            code = str(item.get("FCODE", "")).strip()
            if not code:
                continue
            quotes[code] = {
                "code": code,
                "name": str(item.get("SHORTNAME", "")).strip(),
                "nav": _parse_float(item.get("NAV")),
                "nav_date": str(item.get("PDATE", "") or "").strip(),
                "change_rate": _parse_float(item.get("NAVCHGRT")),
                "est_nav": _parse_float(item.get("GSZ")),
                "est_rate": _parse_float(item.get("GSZZL")),
                "gztime": str(item.get("GZTIME", "") or "").strip(),
                "source": "eastmoney",
            }
    except Exception:
        pass

    missing = [c for c in clean_codes if c not in quotes]
    if missing:
        try:
            fallback = fetch_tencent_quotes(missing)
            quotes.update(fallback)
        except Exception:
            pass

    need_intraday = [
        c for c in clean_codes if c in quotes and quotes[c].get("est_rate") is None
    ]
    if need_intraday:
        try:
            sina_map = fetch_sina_intraday_quotes(need_intraday)
            for c, sq in sina_map.items():
                target = quotes.get(c)
                if not target:
                    continue
                if target.get("est_nav") is None and sq.get("est_nav") is not None:
                    target["est_nav"] = sq["est_nav"]
                if target.get("est_rate") is None and sq.get("est_rate") is not None:
                    target["est_rate"] = sq["est_rate"]
                if not target.get("gztime") and sq.get("gztime"):
                    target["gztime"] = sq["gztime"]
        except (Exception, StopIteration):
            pass

    return quotes


def search_funds(keyword: str, limit: int = 15) -> list[dict[str, Any]]:
    """按关键词搜索公募基金（仅返回基金类 CATEGORY=700）。"""
    kw = keyword.strip()
    if not kw:
        return []
    url = "https://fundsuggest.eastmoney.com/FundSearch/api/FundSearchAPI.ashx"
    resp = requests.get(
        url,
        params={"m": "1", "key": kw},
        headers=EASTMONEY_HEADERS,
        timeout=10,
    )
    resp.raise_for_status()
    payload = resp.json()

    results: list[dict[str, Any]] = []
    for item in payload.get("Datas") or []:
        if item.get("CATEGORY") != 700:
            continue
        base = item.get("FundBaseInfo") or {}
        code = str(item.get("CODE", "")).strip()
        if not code:
            continue
        results.append({
            "code": code,
            "name": str(base.get("SHORTNAME") or item.get("NAME") or "").strip(),
            "company": str(base.get("JJGS") or "").strip(),
            "nav": _parse_float(base.get("DWJZ")),
            "nav_date": str(base.get("FSRQ") or "").strip(),
        })
        if len(results) >= limit:
            break
    return results


def parse_trade_status_html(html: str) -> str:
    """从天天基金详情页 HTML 中提取交易状态及单日限购文案。"""
    clean = re.sub(r"<[^>]+>|&nbsp;|\s+", " ", html)
    match = re.search(r"交易状态：\s*(.*?)\s*(?:购买手续费|成立日期|基金经理)", clean)
    return match.group(1).strip() if match else ""


def parse_tracking_error_html(html: str) -> str:
    """从天天基金特色数据页 HTML 中提取跟踪误差。"""
    clean = re.sub(r"<[^>]+>|&nbsp;|\s+", " ", html)
    match = re.search(r"跟踪误差\s+([\d.]+%|--)", clean)
    return match.group(1).strip() if match else "--"


def parse_jsonp_payload(text: str) -> dict[str, Any]:
    start = text.index("(") + 1
    end = text.rindex(")")
    return json.loads(text[start:end])


def fetch_fund_profile(code: str) -> dict[str, Any]:
    """拉取单只基金的费率、规模、基准、实时限购状态、跟踪误差及最新申赎公告。"""
    c = code.strip()
    profile: dict[str, Any] = {
        "code": c,
        "name": "",
        "type": "",
        "management_fee": "--",
        "trustee_fee": "--",
        "sales_fee": "--",
        "annual_fee_pct": None,
        "size_yi": None,
        "established_date": "",
        "benchmark": "",
        "trade_status": "",
        "tracking_error": "--",
        "latest_limit_notice": "",
    }

    # 1. 费率 / 规模 / 基准详情
    try:
        resp = requests.get(
            "https://fundmobapi.eastmoney.com/FundMNewApi/FundMNDetailInformation",
            params={
                "FCODE": c,
                "plat": "Iphone",
                "product": "EFund",
                "version": "6.2.8",
                "deviceid": "fund-lookup",
            },
            headers=EASTMONEY_HEADERS,
            timeout=10,
        )
        resp.raise_for_status()
        data = resp.json().get("Datas") or {}
        if data:
            mgr = str(data.get("MGREXP") or "--").strip()
            trust = str(data.get("TRUSTEXP") or "--").strip()
            sales = str(data.get("SALESEXP") or "--").strip()
            mgr_val = _parse_percent(mgr) or 0.0
            trust_val = _parse_percent(trust) or 0.0
            sales_val = _parse_percent(sales) or 0.0
            has_fee = any(_parse_percent(x) is not None for x in (mgr, trust, sales))
            endnav = _parse_float(data.get("ENDNAV"))
            profile.update({
                "name": str(data.get("SHORTNAME") or "").strip(),
                "type": str(data.get("FTYPE") or "").strip(),
                "management_fee": mgr,
                "trustee_fee": trust,
                "sales_fee": sales,
                "annual_fee_pct": round(mgr_val + trust_val + sales_val, 4) if has_fee else None,
                "size_yi": round(endnav / 1e8, 2) if endnav is not None else None,
                "established_date": str(data.get("ESTABDATE") or "").strip(),
                "benchmark": str(data.get("BENCH") or "").strip(),
            })
    except Exception:
        pass

    # 2. 实时申购状态与单日限购金额
    try:
        resp = requests.get(f"https://fund.eastmoney.com/{c}.html", headers=EASTMONEY_HEADERS, timeout=10)
        resp.raise_for_status()
        resp.encoding = "utf-8"
        profile["trade_status"] = parse_trade_status_html(resp.text)
    except Exception:
        pass

    # 3. 跟踪误差
    try:
        resp = requests.get(f"https://fundf10.eastmoney.com/tsdata_{c}.html", headers=EASTMONEY_HEADERS, timeout=10)
        resp.raise_for_status()
        resp.encoding = "utf-8"
        profile["tracking_error"] = parse_tracking_error_html(resp.text)
    except Exception:
        pass

    # 4. 最新申购/定投/限额公告 (type=5)
    try:
        resp = requests.get(
            "https://api.fund.eastmoney.com/f10/jjgg",
            params={"callback": "j", "fundcode": c, "pageIndex": "1", "pageSize": "10", "type": "5"},
            headers=EASTMONEY_HEADERS,
            timeout=10,
        )
        resp.raise_for_status()
        data = parse_jsonp_payload(resp.text)
        for item in data.get("Data") or []:
            title = str(item.get("TITLE") or "").strip()
            pub_date = str(item.get("PUBLISHDATE") or "")[:10]
            if any(k in title for k in ("申购", "定期定额", "大额", "暂停", "恢复")):
                profile["latest_limit_notice"] = f"{pub_date}: {title}"
                break
    except Exception:
        pass

    return profile


def _format_quote_line(q: dict[str, Any]) -> str:
    nav = f"{q['nav']:.4f}" if q.get("nav") is not None else "--"
    ch = f"{q['change_rate']:+.2f}%" if q.get("change_rate") is not None else "--"
    est = ""
    if q.get("est_rate") is not None:
        est = f" | 盘中估算: {q['est_rate']:+.2f}% ({q.get('gztime') or ''})"
    return f"  最新净值({q.get('nav_date') or '--'}): {nav} ({ch}){est} [{q.get('source', '')}]"


def _format_profile_block(p: dict[str, Any], q: dict[str, Any] | None = None) -> str:
    fee_sum = f"{p['annual_fee_pct']:.2f}%/年" if p.get("annual_fee_pct") is not None else "--"
    size = f"{p['size_yi']:.2f}亿" if p.get("size_yi") is not None else "--"
    lines = [
        f"[{p['code']}] {p.get('name') or (q or {}).get('name') or '--'}  ({p.get('type') or '--'})",
    ]
    if q:
        lines.append(_format_quote_line(q))
    lines.append(
        f"  年费率合计: {fee_sum} (管理 {p['management_fee']} / 托管 {p['trustee_fee']} / 销售 {p['sales_fee']})"
        f" | 规模: {size} | 跟踪误差: {p['tracking_error']}"
    )
    lines.append(f"  交易状态: {p.get('trade_status') or '--'}")
    if p.get("latest_limit_notice"):
        lines.append(f"  最新限购公告: {p['latest_limit_notice']}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="公开免 Key 基金行情、费率与限购状态查询工具")
    parser.add_argument("codes", nargs="*", help="6 位基金代码列表，如 016452 019736 096001")
    parser.add_argument("--search", help="按关键词搜索基金代码")
    parser.add_argument("--limit", type=int, default=10, help="搜索结果条数上限（默认 10）")
    parser.add_argument("--json", action="store_true", help="输出结构化 JSON")
    args = parser.parse_args(argv)

    if args.search:
        items = search_funds(args.search, limit=max(1, args.limit))
        if args.json:
            print(json.dumps(items, ensure_ascii=False, indent=2))
            return 0
        if not items:
            print(f"未找到与「{args.search}」匹配的基金")
            return 0
        for it in items:
            nav = f"{it['nav']:.4f}" if it.get("nav") is not None else "--"
            print(f"{it['code']} | {it['name']} | {it['company'] or '--'} | 净值({it['nav_date'] or '--'}): {nav}")
        return 0

    if not args.codes:
        parser.print_help()
        return 1

    quotes = fetch_quotes(args.codes)
    results = []
    for code in args.codes:
        profile = fetch_fund_profile(code)
        quote = quotes.get(code.strip())
        results.append({"profile": profile, "quote": quote})

    if args.json:
        print(json.dumps(results, ensure_ascii=False, indent=2))
        return 0

    for entry in results:
        print(_format_profile_block(entry["profile"], entry["quote"]))
        print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
