import os
import json
import tempfile
import unittest
from datetime import datetime, date
from unittest.mock import patch, MagicMock

from fund_intraday_alert import (
    CST,
    DEFAULT_STRATEGY_DESCRIPTION,
    INTRADAY_DECISION_END,
    INTRADAY_DECISION_START,
    MARKET_CALLOUT_MARKER,
    analyze_recent_trades,
    build_alert_message,
    build_intraday_decision_summary,
    evaluate_intraday_portfolio,
    export_quotes_snapshot,
    fetch_realtime_quotes,
    fetch_recent_trades,
    fetch_sina_quotes,
    fetch_target_etf_quotes,
    get_notion_funds,
    has_today_notion_decision,
    is_cn_trade_day,
    is_decision_window,
    is_trading_hours,
    is_us_qdii_fund,
    load_state,
    main,
    parse_daily_limit_from_html,
    save_state,
    send_bark_alert,
    shorten_fund_name,
    sync_notion_intraday_decision,
)


class FundIntradayAlertTest(unittest.TestCase):
    def test_is_trading_hours_weekends(self) -> None:
        # 2026-09-12 为周六
        dt_sat = datetime(2026, 9, 12, 10, 30, tzinfo=CST)
        is_trading, reason = is_trading_hours(dt_sat)
        self.assertFalse(is_trading)
        self.assertEqual(reason, "周末休市")

    def test_is_trading_hours_workday_sessions(self) -> None:
        # 2026-09-11 为周五
        # 10:00 早盘静音
        dt_morning = datetime(2026, 9, 11, 10, 0, tzinfo=CST)
        is_trading, reason = is_trading_hours(dt_morning)
        self.assertFalse(is_trading)
        self.assertEqual(reason, "早盘静音时段(仅午盘12:55后提醒)")

        # 12:00 午休
        dt_lunch = datetime(2026, 9, 11, 12, 0, tzinfo=CST)
        is_trading, reason = is_trading_hours(dt_lunch)
        self.assertFalse(is_trading)

        # 14:00 午盘
        dt_afternoon = datetime(2026, 9, 11, 14, 0, tzinfo=CST)
        is_trading, reason = is_trading_hours(dt_afternoon)
        self.assertTrue(is_trading)
        self.assertEqual(reason, "午盘时段")

        # 18:00 盘后
        dt_night = datetime(2026, 9, 11, 18, 0, tzinfo=CST)
        is_trading, reason = is_trading_hours(dt_night)
        self.assertFalse(is_trading)

    def test_is_trading_hours_monday_morning(self) -> None:
        # 2026-09-14 为周一，10:00 处于早盘静音时段，14:30 属于午盘提醒时段
        dt_mon = datetime(2026, 9, 14, 10, 0, tzinfo=CST)
        is_trading, reason = is_trading_hours(dt_mon)
        self.assertFalse(is_trading)
        self.assertEqual(reason, "早盘静音时段(仅午盘12:55后提醒)")

        dt_mon_pm = datetime(2026, 9, 14, 14, 30, tzinfo=CST)
        is_trading_pm, reason_pm = is_trading_hours(dt_mon_pm)
        self.assertTrue(is_trading_pm)
        self.assertEqual(reason_pm, "午盘时段")

    def test_is_cn_trade_day_weekend(self) -> None:
        sat = date(2026, 9, 12)
        self.assertFalse(is_cn_trade_day(sat))

    @patch("fund_intraday_alert.requests.get")
    def test_send_bark_alert_get_success(self, mock_get: MagicMock) -> None:
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {"code": 200, "message": "success"}
        mock_get.return_value = mock_resp

        with patch("fund_intraday_alert.BARK_URL", "https://bark.example.com/TEST_KEY/Body"):
            ok = send_bark_alert("测试标题", "测试内容")
            self.assertTrue(ok)
            mock_get.assert_called_once()
            endpoint = mock_get.call_args[0][0]
            self.assertIn("https://bark.example.com/TEST_KEY/", endpoint)
            self.assertEqual(mock_get.call_args[1]["allow_redirects"], False)
            self.assertEqual(
                mock_get.call_args[1]["params"]["url"],
                "https://guoyingwei6.github.io/fund-monitor/",
            )

    @patch("fund_intraday_alert.requests.get")
    def test_send_bark_alert_rejects_bad_status_or_business_code(
        self, mock_get: MagicMock
    ) -> None:
        bad_biz = MagicMock()
        bad_biz.status_code = 200
        bad_biz.json.return_value = {"code": 400, "message": "bad request"}
        mock_get.return_value = bad_biz

        with patch("fund_intraday_alert.BARK_URL", "https://bark.example.com/TEST_KEY/Body"):
            self.assertFalse(send_bark_alert("标题", "内容"))

        bad_http = MagicMock()
        bad_http.status_code = 500
        mock_get.return_value = bad_http

        with patch("fund_intraday_alert.BARK_URL", "https://bark.example.com/TEST_KEY/Body"):
            self.assertFalse(send_bark_alert("标题", "内容"))

    def test_state_save_and_load(self) -> None:
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as tf:
            tmp_path = tf.name

        try:
            with patch("fund_intraday_alert.STATE_FILE", tmp_path):
                state = {"000015:up": {"date": "2026-09-11", "rate": 1.5}}
                save_state(state)
                loaded = load_state()
                self.assertEqual(loaded, state)
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)

    @patch("fund_intraday_alert.requests.get")
    def test_fetch_sina_quotes(self, mock_get: MagicMock) -> None:
        mock_resp = MagicMock()
        mock_resp.text = 'var hq_str_fu_022459="易方达中证A500ETF联接A,10:38:00,1.2293,1.2319,1.2319,-0.1138,-0.2122,2026-09-14,1.2268,-0.4137";'
        mock_get.return_value = mock_resp

        quotes = fetch_sina_quotes(["022459"])
        self.assertIn("022459", quotes)
        q = quotes["022459"]
        self.assertEqual(q["code"], "022459")
        self.assertEqual(q["name"], "易方达中证A500ETF联接A")
        self.assertEqual(q["est_rate"], -0.2122)
        self.assertEqual(q["est_nav"], 1.2293)
        self.assertEqual(q["gztime"], "2026-09-14 10:38:00")
        self.assertEqual(q["nav"], 1.2319)
        self.assertEqual(q["nav_date"], "2026-09-14")

    @patch("fund_intraday_alert.fetch_sina_quotes")
    @patch("fund_intraday_alert.fetch_eastmoney_quotes")
    def test_fetch_realtime_quotes_fallback_to_sina(
        self, mock_eastmoney: MagicMock, mock_sina: MagicMock
    ) -> None:
        # 东财返回 GSZZL 为空（est_rate 为 None）且 gztime 为空
        mock_eastmoney.return_value = {
            "022459": {
                "code": "022459",
                "name": "易方达中证A500",
                "est_nav": None,
                "est_rate": None,
                "gztime": "",
                "nav": 1.2319,
                "nav_date": "2026-09-11",
            }
        }
        # 新浪返回盘中实时估值与时间
        mock_sina.return_value = {
            "022459": {
                "code": "022459",
                "name": "易方达中证A500ETF联接A",
                "est_nav": 1.2273,
                "est_rate": -0.37,
                "gztime": "2026-09-14 10:15:00",
                "nav": 1.2319,
                "nav_date": "",
            }
        }

        quotes = fetch_realtime_quotes(["022459"])
        self.assertIn("022459", quotes)
        q = quotes["022459"]
        # 验证新浪补充了盘中估值与估值时间，同时保留了东财的净值信息
        self.assertEqual(q["est_rate"], -0.37)
        self.assertEqual(q["est_nav"], 1.2273)
        self.assertEqual(q["gztime"], "2026-09-14 10:15:00")
        self.assertEqual(q["nav"], 1.2319)
        self.assertEqual(q["nav_date"], "2026-09-11")

    def test_export_quotes_snapshot(self) -> None:
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as tf:
            tmp_path = tf.name

        try:
            sample = {
                "022459": {
                    "code": "022459",
                    "name": "易方达中证A500ETF联接A",
                    "est_rate": -0.25,
                    "est_nav": 1.2288,
                }
            }
            export_quotes_snapshot(sample, tmp_path)
            with open(tmp_path, "r", encoding="utf-8") as f:
                payload = json.load(f)
            self.assertIn("quotes", payload)
            self.assertEqual(payload["quotes"]["022459"]["est_rate"], -0.25)
            self.assertEqual(payload["source"], "cloud-actions")
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)

    def test_is_us_qdii_fund_excludes_ashare_sp_dividend(self) -> None:
        self.assertFalse(is_us_qdii_fund("南方标普红利低波50ETF联接A", "008163"))
        self.assertTrue(is_us_qdii_fund("天弘纳斯达克100指数发起(QDII)D", "022525"))
        self.assertTrue(is_us_qdii_fund("南方纳斯达克100指数A", "016452"))
        self.assertTrue(is_us_qdii_fund("国泰纳斯达克100指数(QDII)", "160213"))
        self.assertTrue(is_us_qdii_fund("博时标普500ETF联接A", "050025"))

    def test_is_trading_hours_post_close_grace_window(self) -> None:
        dt_grace = datetime(2026, 12, 24, 15, 30, tzinfo=CST)
        is_trading, reason = is_trading_hours(dt_grace)
        self.assertTrue(is_trading)
        self.assertEqual(reason, "收盘复盘兜底时段")

        dt_after = datetime(2026, 12, 24, 16, 31, tzinfo=CST)
        is_trading_after, _ = is_trading_hours(dt_after)
        self.assertFalse(is_trading_after)

    @patch("fund_intraday_alert.requests.get")
    def test_fetch_target_etf_quotes_domestic_and_ndx(self, mock_get: MagicMock) -> None:
        etf_fields = ["0"] * 35
        etf_fields[1] = "A500ETF易方达"
        etf_fields[30] = "20261224131033"
        etf_fields[32] = "-0.29"
        ndx_fields = ["200", "纳斯达克100", ".NDX", "27865.04", "336.78", "1.22", "1", "2"]
        mock_resp = MagicMock()
        mock_resp.text = (
            f'v_sz159361="{"~".join(etf_fields)}";\n'
            f'v_s_usNDX="{"~".join(ndx_fields)}";\n'
        )
        mock_get.return_value = mock_resp

        base = {
            "022459": {"name": "易方达中证A500ETF联接A", "nav": 1.0632, "nav_date": "2026-12-23"},
            "022525": {"name": "天弘纳斯达克100指数发起(QDII)D", "nav": 1.2500, "nav_date": "2026-12-22"},
        }
        quotes = fetch_target_etf_quotes(["022459", "022525"], base)
        self.assertEqual(quotes["022459"]["est_rate"], -0.28)
        self.assertEqual(quotes["022459"]["gztime"], "2026-12-24 13:10:33")
        self.assertEqual(quotes["022459"]["est_nav"], 1.0602)
        self.assertTrue(quotes["022459"]["is_domestic_live"])

        self.assertEqual(quotes["022525"]["est_rate"], 1.16)
        self.assertEqual(quotes["022525"]["gztime"], "隔夜美股收盘")
        self.assertEqual(quotes["022525"]["underlying"], "s_usNDX")
        self.assertFalse(quotes["022525"]["is_domestic_live"])

    @patch("fund_intraday_alert.requests.post")
    def test_get_notion_funds_skips_cleared_satellite_keeps_active_targets(
        self, mock_post: MagicMock
    ) -> None:
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "results": [
                {
                    "properties": {
                        "基金代码": {"rich_text": [{"plain_text": "002611"}]},
                        "基金名称": {"title": [{"plain_text": "博时黄金ETF联接C"}]},
                        "资产层": {"select": {"name": "股票层"}},
                        "功能定位": {"select": {"name": "卫星清退"}},
                        "持有份额": {"number": 0},
                        "目标占比": {"rich_text": [{"plain_text": "0%"}]},
                    }
                },
                {
                    "properties": {
                        "基金代码": {"rich_text": [{"plain_text": "008163"}]},
                        "基金名称": {"title": [{"plain_text": "南方标普红利低波50ETF联接A"}]},
                        "资产层": {"select": {"name": "股票层"}},
                        "功能定位": {"select": {"name": "A股红利"}},
                        "持有份额": {"number": 0},
                        "目标占比": {"rich_text": [{"plain_text": "15%"}]},
                    }
                },
            ]
        }
        mock_post.return_value = mock_resp

        with patch("fund_intraday_alert.NOTION_TOKEN", "test-token"):
            funds = get_notion_funds()
        codes = [f["fund_code"] for f in funds]
        self.assertNotIn("002611", codes)
        self.assertIn("008163", codes)
        self.assertEqual(funds[0]["target_ratio"], 0.15)

    @patch("fund_intraday_alert.fetch_sina_quotes")
    @patch("fund_intraday_alert.fetch_target_etf_quotes")
    @patch("fund_intraday_alert.fetch_eastmoney_quotes")
    def test_fetch_realtime_quotes_target_etf_priority_over_sina(
        self, mock_em: MagicMock, mock_etf: MagicMock, mock_sina: MagicMock
    ) -> None:
        mock_em.return_value = {
            "022459": {"code": "022459", "name": "A500", "est_nav": None, "est_rate": None, "gztime": "", "nav": 1.06, "nav_date": "2026-12-23"},
            "018463": {"code": "018463", "name": "德邦", "est_nav": None, "est_rate": None, "gztime": "", "nav": 0.78, "nav_date": "2026-12-23"},
        }
        mock_etf.return_value = {
            "022459": {
                "code": "022459",
                "name": "A500ETF易方达",
                "est_nav": 1.057,
                "est_rate": -0.28,
                "gztime": "2026-12-24 13:10:33",
                "nav": 1.06,
                "nav_date": "2026-12-23",
                "quote_source": "场内目标ETF实时现价×95%(A500ETF易方达)",
                "underlying": "sz159361",
                "is_domestic_live": True,
            }
        }
        mock_sina.return_value = {
            "018463": {
                "code": "018463",
                "name": "德邦稳盈增长灵活配置混合C",
                "est_nav": 0.81,
                "est_rate": 3.5,
                "gztime": "2026-12-24 13:10:00",
                "nav": 0.78,
                "nav_date": "2026-12-24",
            }
        }

        quotes = fetch_realtime_quotes(["022459", "018463"], use_target_etf=True)
        mock_sina.assert_called_once_with(["018463"])
        self.assertEqual(quotes["022459"]["est_rate"], -0.28)
        self.assertEqual(quotes["022459"]["underlying"], "sz159361")
        self.assertEqual(quotes["018463"]["est_rate"], 3.5)
        self.assertIn("前十重仓股估算", quotes["018463"]["quote_source"])

    # ── 新增：Notion 字段读取、流水测算、14:35 决策引擎测试 ──────────

    @patch("fund_intraday_alert.requests.post")
    def test_get_notion_funds_reads_role_rich_text_first_and_extra_fields(
        self, mock_post: MagicMock
    ) -> None:
        mock_resp = MagicMock()
        mock_resp.json.return_value = {
            "results": [
                {
                    "id": "page-a500",
                    "properties": {
                        "基金代码": {"rich_text": [{"plain_text": "022459"}]},
                        "基金名称": {"title": [{"plain_text": "易方达中证A500ETF联接A"}]},
                        "资产层": {"select": {"name": "股票层"}},
                        "功能定位": {
                            "rich_text": [{"plain_text": "A股宽基"}],
                            "select": {"name": "旧选项"},
                        },
                        "持有份额": {"number": 1000},
                        "目标占比": {"rich_text": [{"plain_text": "25%"}]},
                        "当前净值": {"number": 1.0632},
                        "估值信号": {"select": {"name": "低估"}},
                        "月定投": {"number": 2000},
                    },
                },
                {
                    "id": "page-sat",
                    "properties": {
                        "基金代码": {"rich_text": [{"plain_text": "025491"}]},
                        "基金名称": {"title": [{"plain_text": "平安卫星ETF联接C"}]},
                        "资产层": {"select": {"name": "股票层"}},
                        "功能定位": {"rich_text": [{"plain_text": "卫星清退"}]},
                        "持有份额": {"number": 500},
                        "目标占比": {"rich_text": [{"plain_text": "0%"}]},
                        "当前净值": {"number": 1.12},
                        "估值信号": {"select": None},
                        "月定投": {"number": None},
                    },
                },
                {
                    "id": "page-blank",
                    "properties": {
                        "基金代码": {"rich_text": [{"plain_text": "000015"}]},
                        "基金名称": {"title": [{"plain_text": "华夏纯债债券A"}]},
                        "资产层": {"select": {"name": "债券层"}},
                        "功能定位": {"select": {"name": "防御债底"}},
                        "持有份额": {"number": 800},
                        "目标占比": {"rich_text": []},
                        "当前净值": {"number": 1.25},
                    },
                },
            ]
        }
        mock_post.return_value = mock_resp

        with patch("fund_intraday_alert.NOTION_TOKEN", "test-token"):
            funds = get_notion_funds()

        by_code = {f["fund_code"]: f for f in funds}
        self.assertEqual(by_code["022459"]["page_id"], "page-a500")
        self.assertEqual(by_code["022459"]["role"], "A股宽基")
        self.assertTrue(by_code["022459"]["has_target"])
        self.assertEqual(by_code["022459"]["prev_nav"], 1.0632)
        self.assertEqual(by_code["022459"]["valuation_signal"], "低估")
        self.assertEqual(by_code["022459"]["monthly_dca"], 2000.0)

        self.assertEqual(by_code["025491"]["role"], "卫星清退")
        self.assertTrue(by_code["025491"]["has_target"])
        self.assertEqual(by_code["025491"]["target_ratio"], 0.0)
        self.assertEqual(by_code["025491"]["valuation_signal"], "暂无")
        self.assertEqual(by_code["025491"]["monthly_dca"], 0.0)

        self.assertEqual(by_code["000015"]["role"], "防御债底")
        self.assertFalse(by_code["000015"]["has_target"])
        self.assertEqual(by_code["000015"]["prev_nav"], 1.25)

    def test_evaluate_portfolio_pure_bond_nav_fallback(self) -> None:
        funds = [
            {
                "page_id": "p-bond-1",
                "fund_code": "000015",
                "fund_name": "华夏纯债债券A",
                "asset_layer": "债券层",
                "role": "债底",
                "shares": 1000.0,
                "target_ratio": 0.20,
                "has_target": True,
                "prev_nav": 1.20,
                "valuation_signal": "正常",
            },
            {
                "page_id": "p-bond-2",
                "fund_code": "000016",
                "fund_name": "示例短债A",
                "asset_layer": "债券层",
                "role": "短债",
                "shares": 500.0,
                "target_ratio": 0.10,
                "has_target": True,
                "prev_nav": 1.10,
                "valuation_signal": "正常",
            },
        ]
        quotes = {
            "000015": {"est_nav": None, "nav": 1.25, "est_rate": None},
            "000016": {"est_nav": None, "nav": None, "est_rate": None},
        }
        evaluated = evaluate_intraday_portfolio(funds, quotes)
        by_code = {x["fund_code"]: x for x in evaluated}
        self.assertEqual(by_code["000015"]["ref_nav"], 1.25)
        self.assertAlmostEqual(by_code["000015"]["projected_value"], 1250.0, places=2)
        self.assertEqual(by_code["000016"]["ref_nav"], 1.10)
        self.assertAlmostEqual(by_code["000016"]["projected_value"], 550.0, places=2)

    @patch("fund_intraday_alert.requests.post")
    def test_fetch_recent_trades_graceful_degradation(self, mock_post: MagicMock) -> None:
        with patch("fund_intraday_alert.NOTION_TOKEN", ""):
            self.assertEqual(fetch_recent_trades(), [])
            mock_post.assert_not_called()

        mock_post.side_effect = RuntimeError("timeout")
        with patch("fund_intraday_alert.NOTION_TOKEN", "test-token"):
            self.assertEqual(fetch_recent_trades(), [])

    def _make_trade_page(
        self,
        fund_page_id: str,
        trade_type: str,
        status: str,
        trade_date: str,
        amount: float = 0.0,
        pending_amount: float | None = None,
        share_delta: float | None = None,
        apply_date: str | None = None,
        confirm_date: str | None = None,
    ) -> dict:
        props = {
            "基金": {"relation": [{"id": fund_page_id}]},
            "类型": {"select": {"name": trade_type}},
            "状态": {"select": {"name": status}},
            "日期": {"date": {"start": trade_date}},
            "金额": {"number": amount},
        }
        if pending_amount is not None:
            props["待确认金额"] = {"number": pending_amount}
        if share_delta is not None:
            props["份额变动"] = {"number": share_delta}
        if apply_date is not None:
            props["买入时间"] = {"date": {"start": apply_date}}
        if confirm_date is not None:
            props["确认日期"] = {"date": {"start": confirm_date}}
        return {"properties": props}

    def test_analyze_recent_trades_in_transit_and_stale_pending(self) -> None:
        today = date(2026, 12, 25)
        funds = [
            {
                "page_id": "p-a500",
                "fund_code": "022459",
                "fund_name": "易方达中证A500ETF联接A",
                "shares": 1000.0,
                "prev_nav": 1.0,
            }
        ]
        quotes = {"022459": {"est_nav": 1.0, "nav": 1.0}}
        trades = [
            # 最新持仓快照 2026-12-20
            self._make_trade_page("p-a500", "持仓快照", "已确认", "2026-12-20", amount=1000.0),
            # 早于快照的待确认买入：忽略（已含在快照里）
            self._make_trade_page("p-a500", "买入", "待确认", "2026-12-19", amount=300.0),
            # 等于快照日期的待确认买入：忽略
            self._make_trade_page("p-a500", "买入", "待确认", "2026-12-20", amount=400.0),
            # 晚于快照且 <=7d 的待确认买入：计入 (+500, 待确认金额优先)
            self._make_trade_page("p-a500", "买入", "待确认", "2026-12-24", amount=100.0, pending_amount=500.0),
            # 晚于快照且 <=7d 的待确认卖出：扣减 (-200)
            self._make_trade_page("p-a500", "卖出", "待确认", "2026-12-23", amount=200.0),
            # 不属于任何已加载基金的流水：跳过
            self._make_trade_page("p-other", "买入", "待确认", "2026-12-24", amount=999.0),
        ]
        info = analyze_recent_trades(funds, trades, quotes, today)["022459"]
        self.assertEqual(info["latest_snapshot_date"], "2026-12-20")
        self.assertEqual(info["in_transit_buy"], 500.0)
        self.assertEqual(info["in_transit_sell"], 200.0)
        self.assertEqual(info["net_in_transit_amount"], 300.0)
        self.assertEqual(info["in_transit_count"], 2)
        self.assertFalse(info["has_stale_pending"])
        self.assertEqual(info["stale_pending_count"], 0)
        # <= 快照日期的两笔买入 (300+400=700) 已计入持有份额且未满 8 天，锁定 700；
        # 未入账的待确认买入 (>快照日, 500) 不得重复锁定持有份额
        self.assertEqual(info["locked_confirmed_shares"], 700.0)
        self.assertEqual(info["penalty_free_shares"], 300.0)

        # 测试 >7d 的过期未更新待确认订单：不计入净在途，标记 stale_pending
        stale_trades = [
            self._make_trade_page("p-a500", "买入", "待确认", "2026-12-10", amount=600.0),
        ]
        stale_info = analyze_recent_trades(funds, stale_trades, quotes, today)["022459"]
        self.assertEqual(stale_info["net_in_transit_amount"], 0.0)
        self.assertEqual(stale_info["in_transit_count"], 0)
        self.assertTrue(stale_info["has_stale_pending"])
        self.assertEqual(stale_info["stale_pending_count"], 1)

        evaluated = evaluate_intraday_portfolio(funds, quotes, {"022459": stale_info})
        summary = build_intraday_decision_summary(
            evaluated, datetime(2026, 12, 25, 14, 35, tzinfo=CST), stale_pending_funds=["易方达中证A500A(022459)"], daily_limits={}
        )
        self.assertIn("待确认超7天", summary["bark_body"])
        self.assertIn("请补快照", summary["notion_block"])

    def test_analyze_recent_trades_fifo_lockup_domestic_vs_qdii(self) -> None:
        today = date(2026, 12, 25)
        funds = [
            {
                "page_id": "p-dom",
                "fund_code": "022459",
                "fund_name": "易方达中证A500ETF联接A",
                "shares": 1000.0,
                "prev_nav": 2.0,
            },
            {
                "page_id": "p-qdii",
                "fund_code": "022525",
                "fund_name": "天弘纳斯达克100指数发起(QDII)D",
                "shares": 1000.0,
                "prev_nav": 2.0,
            },
        ]
        quotes = {
            "022459": {"est_nav": 2.0, "nav": 2.0},
            "022525": {"est_nav": 2.0, "nav": 2.0},
        }
        trades = [
            # 国内 confirm_date=12-20 -> (26 - 20)=6 < 7 锁定 (share_delta=100)
            self._make_trade_page("p-dom", "买入", "已确认", "2026-12-19", amount=200.0, share_delta=100.0, confirm_date="2026-12-20"),
            # 国内 confirm_date=12-19 -> (26 - 19)=7 解锁
            self._make_trade_page("p-dom", "买入", "已确认", "2026-12-18", amount=200.0, share_delta=120.0, confirm_date="2026-12-19"),
            # 国内无 confirm_date，apply_date=12-18 -> 7d < 8d 锁定，金额折算 300/2.0 = 150 份
            self._make_trade_page("p-dom", "买入", "已确认", "2026-12-18", amount=300.0, apply_date="2026-12-18"),
            # 国内无 confirm_date，apply_date=12-17 -> 8d >= 8d 解锁
            self._make_trade_page("p-dom", "买入", "已确认", "2026-12-17", amount=400.0, apply_date="2026-12-17"),
            # 国内未反映的待确认买入：不得重复锁定
            self._make_trade_page("p-dom", "买入", "待确认", "2026-12-24", amount=500.0, share_delta=250.0),

            # QDII 无 confirm_date，apply_date=12-16 -> 9d < 10d 锁定 (share_delta=200)
            self._make_trade_page("p-qdii", "买入", "已确认", "2026-12-16", amount=400.0, share_delta=200.0, apply_date="2026-12-16"),
            # QDII 无 confirm_date，apply_date=12-15 -> 10d >= 10d 解锁
            self._make_trade_page("p-qdii", "买入", "已确认", "2026-12-15", amount=400.0, share_delta=150.0, apply_date="2026-12-15"),
        ]
        info = analyze_recent_trades(funds, trades, quotes, today)
        self.assertEqual(info["022459"]["locked_confirmed_shares"], 250.0)
        self.assertEqual(info["022459"]["penalty_free_shares"], 750.0)
        self.assertEqual(info["022525"]["locked_confirmed_shares"], 200.0)
        self.assertEqual(info["022525"]["penalty_free_shares"], 800.0)

    def test_dual_track_buy_rebalance_and_tactical_drop(self) -> None:
        now = datetime(2026, 12, 25, 14, 35, tzinfo=CST)
        # 场景 A: 低配 rebal buy (含在途资金提示) + 平衡态大跌有 monthly_dca + 平衡态大跌无 monthly_dca
        funds = [
            {
                "page_id": "p1",
                "fund_code": "008163",
                "fund_name": "红利低波50",
                "asset_layer": "股票层",
                "role": "A股红利",
                "shares": 1000.0,
                "target_ratio": 0.30,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
                "monthly_dca": 1000.0,
            },
            {
                "page_id": "p2",
                "fund_code": "022459",
                "fund_name": "中证A500",
                "asset_layer": "股票层",
                "role": "A股宽基",
                "shares": 3500.0,
                "target_ratio": 0.35,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "低估",
                "monthly_dca": 2000.0,
            },
            {
                "page_id": "p3",
                "fund_code": "021457",
                "fund_name": "港股红利",
                "asset_layer": "股票层",
                "role": "港股红利",
                "shares": 3500.0,
                "target_ratio": 0.35,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
                "monthly_dca": 0.0,
            },
        ]
        quotes = {
            "008163": {"est_nav": 1.0, "est_rate": -2.0},
            "022459": {"est_nav": 1.0, "est_rate": -1.8},
            "021457": {"est_nav": 1.0, "est_rate": -1.6},
        }
        trade_info = {
            "008163": {"net_in_transit_amount": 500.0, "in_transit_count": 1, "penalty_free_shares": 1000.0},
        }
        evaluated = evaluate_intraday_portfolio(funds, quotes, trade_info)
        # total = 1500 + 3500 + 3500 = 8500; 008163 = 17.6% vs 30% -> 建议买入，受周预算 ¥500 控速
        summary = build_intraday_decision_summary(evaluated, now, daily_limits={})
        self.assertTrue(summary["has_action"])
        self.assertEqual(summary["level"], "timeSensitive")
        types_by_code = {a["fund_code"]: a for a in summary["actions"]}
        self.assertEqual(types_by_code["008163"]["type"], "rebalance_buy")
        self.assertEqual(types_by_code["008163"]["text"], "🟢 买入｜红利低波50 (008163)｜买 ¥500")
        self.assertIn("本月已投 ¥0/¥2,000", summary["title"])
        # 不再包含冗长解释、偏离范围、备注和 URL
        self.assertNotIn("偏离范围", summary["bark_body"])
        self.assertNotIn("备注:", summary["bark_body"])
        self.assertNotIn("查看详情", summary["bark_body"])
        # 022459 偏离 +6.2% (>= +5%) -> 大跌但被纪律抑制，不得触发加仓！
        self.assertNotIn("022459", types_by_code)
        self.assertNotIn("021457", types_by_code)

        # 场景 B: 平衡态大跌，有 monthly_dca 按月定投÷4×倍率；无 monthly_dca 按 ¥2,000×目标占比÷4×倍率
        funds_bal = [
            {
                "page_id": "p-a",
                "fund_code": "022459",
                "fund_name": "中证A500",
                "asset_layer": "股票层",
                "role": "A股宽基",
                "shares": 5000.0,
                "target_ratio": 0.50,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "低估",
                "monthly_dca": 2000.0,
            },
            {
                "page_id": "p-b",
                "fund_code": "021457",
                "fund_name": "港股红利",
                "asset_layer": "股票层",
                "role": "港股红利",
                "shares": 5000.0,
                "target_ratio": 0.50,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
                "monthly_dca": 0.0,
            },
        ]
        quotes_bal = {
            "022459": {"est_nav": 1.0, "est_rate": -2.0},
            "021457": {"est_nav": 1.0, "est_rate": -2.0},
        }
        eval_bal = evaluate_intraday_portfolio(funds_bal, quotes_bal)
        sum_bal = build_intraday_decision_summary(eval_bal, now, daily_limits={})
        act_bal = {a["fund_code"]: a for a in sum_bal["actions"]}
        # 低估平衡态倍率 150%，(2000/4)*1.5 = 750
        self.assertEqual(act_bal["022459"]["type"], "tactical_buy")
        self.assertEqual(act_bal["022459"]["amount"], 750.0)
        self.assertEqual(act_bal["022459"]["text"], "🟢 买入｜中证A500 (022459)｜买 ¥750")
        # 无月定投基数时自动按总预算兜底：(2000 * 0.5 / 4) * 1.0 = 250
        self.assertEqual(act_bal["021457"]["type"], "tactical_buy")
        self.assertEqual(act_bal["021457"]["amount"], 250.0)
        self.assertEqual(act_bal["021457"]["text"], "🟢 买入｜港股红利 (021457)｜买 ¥250")

        # 场景 C: 估值「高估」即使未超配也抑制战术加仓
        funds_bal[1]["valuation_signal"] = "高估"
        eval_hv = evaluate_intraday_portfolio(funds_bal, quotes_bal)
        sum_hv = build_intraday_decision_summary(eval_hv, now, daily_limits={})
        self.assertNotIn("021457", {a["fund_code"] for a in sum_hv["actions"]})

    def test_tiered_stop_profit_standalone_and_shared_bucket(self) -> None:
        now = datetime(2026, 12, 25, 14, 35, tzinfo=CST)
        # total = 10000:
        # 008163: 5600 / 10000 = 56% vs 50% (+6% 软超配, 正常) -> 持有 + 暂停
        # 022459: 4400 / 10000 = 44% vs 50% (-6%) -> 建议买入
        funds_soft = [
            {
                "page_id": "p1",
                "fund_code": "008163",
                "fund_name": "红利低波50",
                "asset_layer": "股票层",
                "role": "A股红利",
                "shares": 5600.0,
                "target_ratio": 0.50,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
            },
            {
                "page_id": "p2",
                "fund_code": "022459",
                "fund_name": "中证A500",
                "asset_layer": "股票层",
                "role": "A股宽基",
                "shares": 4400.0,
                "target_ratio": 0.50,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "低估",
            },
        ]
        ev_soft = {x["fund_code"]: x for x in evaluate_intraday_portfolio(funds_soft, {})}
        self.assertEqual(ev_soft["008163"]["suggestion"], "持有")
        self.assertEqual(ev_soft["008163"]["dca_suggestion"], "暂停")

        # +5% 边界即使「低估」也必须暂停定投
        funds_soft[0]["shares"] = 5500.0
        funds_soft[0]["valuation_signal"] = "低估"
        funds_soft[1]["shares"] = 4500.0
        ev_edge = {x["fund_code"]: x for x in evaluate_intraday_portfolio(funds_soft, {})}
        self.assertEqual(ev_edge["008163"]["suggestion"], "持有")
        self.assertEqual(ev_edge["008163"]["dca_suggestion"], "暂停")

        # +6% 且「高估」：
        #   默认方案 A（allow_core_sell=False）：主线不赎回，保持「持有」+「暂停」
        funds_soft[0]["shares"] = 5600.0
        funds_soft[0]["valuation_signal"] = "高估"
        funds_soft[1]["shares"] = 4400.0
        ev_scheme_a = {x["fund_code"]: x for x in evaluate_intraday_portfolio(funds_soft, {})}
        self.assertEqual(ev_scheme_a["008163"]["suggestion"], "持有")
        self.assertEqual(ev_scheme_a["008163"]["dca_suggestion"], "暂停")
        sum_a = build_intraday_decision_summary(list(ev_scheme_a.values()), now, daily_limits={})
        self.assertEqual([a for a in sum_a["actions"] if a["type"] == "rebalance_sell"], [])

        #   方案 B（allow_core_sell=True）：建议卖出 + 暂停，输出直接可填支付宝的份数与约合金额
        ev_hv = evaluate_intraday_portfolio(
            funds_soft,
            {},
            {"008163": {"locked_confirmed_shares": 600.0, "penalty_free_shares": 5000.0}},
            allow_core_sell=True,
        )
        ev_hv_map = {x["fund_code"]: x for x in ev_hv}
        self.assertEqual(ev_hv_map["008163"]["suggestion"], "建议卖出")
        self.assertEqual(ev_hv_map["008163"]["dca_suggestion"], "暂停")
        sum_hv = build_intraday_decision_summary(ev_hv, now, daily_limits={})
        sell_action = next(a for a in sum_hv["actions"] if a["type"] == "rebalance_sell")
        self.assertEqual(sell_action["text"], "🔴 减仓｜红利低波50 (008163)｜部分卖出 600.00 份（约 ¥600）")
        # 买单排在卖单前面
        self.assertEqual(sum_hv["actions"][0]["type"], "rebalance_buy")

        # >= +8% 硬超配 + 共享桶（方案 B 下逐行输出免罚份数与约合金额）
        shared_funds = [
            {
                "page_id": "p-old",
                "fund_code": "160213",
                "fund_name": "国泰纳指老",
                "asset_layer": "股票层",
                "role": "美股科技",
                "shares": 3000.0,
                "target_ratio": 0.0,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
            },
            {
                "page_id": "p-new",
                "fund_code": "022525",
                "fund_name": "天弘纳指新",
                "asset_layer": "股票层",
                "role": "美股科技",
                "shares": 2800.0,
                "target_ratio": 0.50,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "低估",
            },
            {
                "page_id": "p-bond",
                "fund_code": "000015",
                "fund_name": "纯债",
                "asset_layer": "债券层",
                "role": "债底",
                "shares": 4200.0,
                "target_ratio": 0.50,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
            },
        ]
        # 美股科技桶 = 5800/10000 = 58% vs 50% (+8.0% 硬超配)
        ev_shared = evaluate_intraday_portfolio(
            shared_funds,
            {},
            {
                "160213": {"locked_confirmed_shares": 0.0, "penalty_free_shares": 3000.0},
                "022525": {"locked_confirmed_shares": 200.0, "penalty_free_shares": 2600.0},
            },
            allow_core_sell=True,
        )
        ev_sh_map = {x["fund_code"]: x for x in ev_shared}
        self.assertEqual(ev_sh_map["160213"]["suggestion"], "建议卖出")
        self.assertEqual(ev_sh_map["022525"]["suggestion"], "建议卖出")
        self.assertEqual(ev_sh_map["022525"]["dca_suggestion"], "暂停")
        sum_shared = build_intraday_decision_summary(ev_shared, now, daily_limits={})
        sell_actions = [a for a in sum_shared["actions"] if a["type"] == "rebalance_sell"]
        self.assertEqual(len(sell_actions), 2)
        sell_texts = "\n".join(a["text"] for a in sell_actions)
        self.assertIn("国泰纳指老 (160213)", sell_texts)
        self.assertIn("天弘纳指新 (022525)", sell_texts)
        self.assertIn("部分卖出", sell_texts)
        self.assertIn("约 ¥", sell_texts)

    def test_satellite_exit_quiet_vs_ring(self) -> None:
        now = datetime(2026, 12, 25, 14, 35, tzinfo=CST)
        funds = [
            {
                "page_id": "p-core",
                "fund_code": "022459",
                "fund_name": "中证A500",
                "asset_layer": "股票层",
                "role": "A股宽基",
                "shares": 9500.0,
                "target_ratio": 1.0,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
            },
            {
                "page_id": "p-sat",
                "fund_code": "025491",
                "fund_name": "平安卫星ETF联接C",
                "asset_layer": "股票层",
                "role": "卫星清退",
                "shares": 500.0,
                "target_ratio": 0.0,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "暂无",
            },
        ]
        # 1) 下跌 -> 静默 passive，不汇报静默观察
        ev_down = evaluate_intraday_portfolio(
            funds,
            {"025491": {"est_nav": 1.0, "est_rate": -0.5}},
            {"025491": {"locked_confirmed_shares": 0.0, "penalty_free_shares": 500.0}},
        )
        s_down = build_intraday_decision_summary(ev_down, now, daily_limits={})
        self.assertFalse(s_down["has_action"])
        self.assertEqual(s_down["level"], "passive")
        self.assertEqual(s_down["title"], "【14:35巡检】今日无操作")
        self.assertNotIn("025491", s_down["bark_body"])
        self.assertNotIn("静默", s_down["bark_body"])

        # 2) 小涨但仍锁定 -> 静默 passive
        ev_locked = evaluate_intraday_portfolio(
            funds,
            {"025491": {"est_nav": 1.0, "est_rate": 0.4}},
            {"025491": {"locked_confirmed_shares": 100.0, "penalty_free_shares": 400.0}},
        )
        s_locked = build_intraday_decision_summary(ev_locked, now, daily_limits={})
        self.assertFalse(s_locked["has_action"])
        self.assertEqual(s_locked["level"], "passive")
        self.assertNotIn("025491", s_locked["bark_body"])

        # 3) 冲高 >= 阈值（仍有锁定份额）-> 响铃 timeSensitive + 「减仓 / 部分卖出 ... （约 ¥...）」
        ev_surge = evaluate_intraday_portfolio(
            funds,
            {"025491": {"est_nav": 1.0, "est_rate": 1.8}},
            {"025491": {"locked_confirmed_shares": 100.0, "penalty_free_shares": 400.0}},
        )
        s_surge = build_intraday_decision_summary(ev_surge, now, daily_limits={})
        self.assertTrue(s_surge["has_action"])
        self.assertEqual(s_surge["level"], "timeSensitive")
        self.assertEqual(s_surge["actions"][0]["text"], "🔴 减仓｜平安卫星C (025491)｜部分卖出 400.00 份（约 ¥400）")

        # 4) 全解锁且飘红 (+0.2%) -> 响铃 timeSensitive + 「清仓 / 全部卖出 ... （约 ¥...）」
        ev_green = evaluate_intraday_portfolio(
            funds,
            {"025491": {"est_nav": 1.0, "est_rate": 0.2}},
            {"025491": {"locked_confirmed_shares": 0.0, "penalty_free_shares": 500.0}},
        )
        s_green = build_intraday_decision_summary(ev_green, now, daily_limits={})
        self.assertTrue(s_green["has_action"])
        self.assertEqual(s_green["level"], "timeSensitive")
        self.assertEqual(s_green["actions"][0]["text"], "🔴 清仓｜平安卫星C (025491)｜全部卖出 500.00 份（约 ¥500）")

    def test_build_alert_message_backward_compat_and_context(self) -> None:
        _, body_plain = build_alert_message(
            "中证A500", "022459", -1.8, 1.5, 1.05, "2026-12-25 13:30:00", "场内ETF"
        )
        self.assertIn("关注是否符合你的分批买入或定投加仓计划", body_plain)
        self.assertNotIn("仓位:", body_plain)

        ctx = {
            "target_pct": 0.30,
            "has_target": True,
            "role": "A股宽基",
            "bucket_pct": 0.36,
            "bucket_target_pct": 0.30,
            "deviation": 0.06,
            "valuation_signal": "正常",
            "dca_suggestion": "暂停",
            "suggestion": "持有",
            "rebalance_amount": 600.0,
            "penalty_free_shares": 1000.0,
            "locked_confirmed_shares": 0.0,
            "monthly_dca": 2000.0,
            "net_in_transit_amount": 0.0,
        }
        _, body_ctx = build_alert_message(
            "中证A500", "022459", -1.8, 1.5, 1.05, "2026-12-25 13:30:00", "场内ETF", decision_ctx=ctx
        )
        self.assertIn("仓位: 36.0% / 30.0% (+6.0%) | 正常", body_ctx)
        self.assertIn("已超配/高估，按纪律不加", body_ctx)
        self.assertEqual(len(body_ctx.splitlines()), 3)

    @patch("fund_intraday_alert.requests.get")
    def test_send_bark_alert_passive_level_and_group(self, mock_get: MagicMock) -> None:
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.json.return_value = {"code": 200, "message": "success"}
        mock_get.return_value = mock_resp

        with patch("fund_intraday_alert.BARK_URL", "https://bark.example.com/TEST_KEY/Body"):
            ok = send_bark_alert("【14:35巡检】今日无操作", "正文", level="passive", group="基金截单决策")
        self.assertTrue(ok)
        params = mock_get.call_args[1]["params"]
        self.assertEqual(params["level"], "passive")
        self.assertEqual(params["group"], "基金截单决策")

    def test_is_decision_window_boundaries_and_force(self) -> None:
        with patch("fund_intraday_alert.FORCE_DECISION_SUMMARY", False):
            # 2026-12-25 为周五
            self.assertFalse(is_decision_window(datetime(2026, 12, 25, 14, 29, tzinfo=CST)))
            self.assertTrue(is_decision_window(datetime(2026, 12, 25, 14, 30, tzinfo=CST)))
            self.assertTrue(is_decision_window(datetime(2026, 12, 25, 14, 55, tzinfo=CST)))
            self.assertFalse(is_decision_window(datetime(2026, 12, 25, 14, 56, tzinfo=CST)))
            # 2026-12-26 为周六
            self.assertFalse(is_decision_window(datetime(2026, 12, 26, 14, 35, tzinfo=CST)))

        with patch("fund_intraday_alert.FORCE_DECISION_SUMMARY", True):
            self.assertTrue(is_decision_window(datetime(2026, 12, 26, 9, 0, tzinfo=CST)))

    @patch("fund_intraday_alert.requests.patch")
    @patch("fund_intraday_alert.requests.get")
    def test_sync_notion_intraday_decision_replaces_block_preserves_prefix_and_tail(
        self, mock_get: MagicMock, mock_patch: MagicMock
    ) -> None:
        existing_desc = "\n".join([
            "🎯 长期投资配置方案：",
            "⚖️ 配置比例：债券20%，股票80%",
            MARKET_CALLOUT_MARKER,
            INTRADAY_DECISION_START,
            "———————————————————————————",
            "🎯 午盘截单决策 2026-12-24 14:35：",
            "• 旧决策内容",
            INTRADAY_DECISION_END,
            "———————————————————————————",
            "📊 市场温度 2026-12-24：",
            "💹 市盈率PE：沪深300 12.5",
        ])
        db_get = MagicMock(status_code=200)
        db_get.json.return_value = {
            "description": [{"plain_text": existing_desc}],
            "parent": {"page_id": "parent-page-1"},
        }
        children_get = MagicMock(status_code=200)
        children_get.json.return_value = {
            "results": [
                {
                    "id": "blk-callout",
                    "type": "paragraph",
                    "paragraph": {"rich_text": [{"plain_text": f"策略\n{MARKET_CALLOUT_MARKER}\n旧"}]},
                }
            ]
        }
        mock_get.side_effect = [db_get, children_get]
        patch_ok = MagicMock(status_code=200)
        mock_patch.return_value = patch_ok

        new_block = "\n".join([
            "———————————————————————————",
            "🎯 午盘截单决策 2026-12-25 14:35：",
            "五桶偏离均在阈值内，继续躺平。",
        ])
        with patch("fund_intraday_alert.NOTION_TOKEN", "test-token"):
            ok = sync_notion_intraday_decision(new_block, "2026-12-25")

        self.assertTrue(ok)
        # 1) DB patch + 2) parent page paragraph patch（不新增 block/embed）
        self.assertEqual(mock_patch.call_count, 2)
        db_content = mock_patch.call_args_list[0][1]["json"]["description"][0]["text"]["content"]
        self.assertIn("🎯 长期投资配置方案：", db_content)
        self.assertIn(MARKET_CALLOUT_MARKER, db_content)
        self.assertNotIn(INTRADAY_DECISION_START, db_content)
        self.assertNotIn(INTRADAY_DECISION_END, db_content)
        self.assertNotIn("旧决策内容", db_content)
        self.assertIn("🎯 午盘截单决策 2026-12-25 14:35：", db_content)
        self.assertIn("📊 市场温度 2026-12-24：", db_content)
        self.assertLess(db_content.index("🎯 午盘截单决策 2026-12-25 14:35："), db_content.index("📊 市场温度 2026-12-24："))
        self.assertLess(len(db_content), 1850)

        page_url = mock_patch.call_args_list[1][0][0]
        self.assertTrue(page_url.endswith("/blocks/blk-callout"))

    @patch("fund_intraday_alert.requests.patch")
    @patch("fund_intraday_alert.requests.get")
    def test_sync_notion_intraday_decision_truncates_under_1850_and_handles_404_parent(
        self, mock_get: MagicMock, mock_patch: MagicMock
    ) -> None:
        db_get = MagicMock(status_code=200)
        db_get.json.return_value = {
            "description": [],
            "parent": {"page_id": "parent-404"},
        }
        children_404 = MagicMock(status_code=404)
        mock_get.side_effect = [db_get, children_404]
        mock_patch.return_value = MagicMock(status_code=200)

        huge_lines = [f"🟢 买｜基金{i} (00000{i})｜" + ("长文本" * 20) for i in range(40)]
        huge_block = "\n".join([
            "———————————————————————————",
            "🎯 午盘截单决策 2026-12-25 14:35：",
            *huge_lines,
        ])
        with patch("fund_intraday_alert.NOTION_TOKEN", "test-token"):
            ok = sync_notion_intraday_decision(huge_block, "2026-12-25")

        self.assertTrue(ok)
        self.assertEqual(mock_patch.call_count, 1)
        written = mock_patch.call_args[1]["json"]["description"][0]["text"]["content"]
        self.assertLess(len(written), 1850)
        self.assertIn(DEFAULT_STRATEGY_DESCRIPTION.splitlines()[0], written)
        self.assertNotIn(INTRADAY_DECISION_START, written)
        self.assertNotIn(INTRADAY_DECISION_END, written)
        self.assertIn("🎯 午盘截单决策 2026-12-25 14:35：", written)
        self.assertIn("…(已截断)", written)

    @patch("fund_intraday_alert.requests.get")
    def test_has_today_notion_decision(self, mock_get: MagicMock) -> None:
        resp = MagicMock(status_code=200)
        resp.json.return_value = {
            "description": [{"plain_text": "🎯 午盘截单决策 2026-12-25 14:35："}]
        }
        mock_get.return_value = resp
        with patch("fund_intraday_alert.NOTION_TOKEN", "test-token"):
            self.assertTrue(has_today_notion_decision("2026-12-25"))
            self.assertFalse(has_today_notion_decision("2026-12-26"))

    @patch("fund_intraday_alert.save_state")
    @patch("fund_intraday_alert.send_bark_alert", return_value=True)
    @patch("fund_intraday_alert.sync_notion_intraday_decision", return_value=True)
    @patch("fund_intraday_alert.has_today_notion_decision")
    @patch("fund_intraday_alert.load_state")
    @patch("fund_intraday_alert.fetch_recent_trades", return_value=[])
    @patch("fund_intraday_alert.export_quotes_snapshot")
    @patch("fund_intraday_alert.fetch_realtime_quotes")
    @patch("fund_intraday_alert.get_notion_funds")
    @patch("fund_intraday_alert.is_cn_trade_day", return_value=True)
    def test_main_decision_summary_once_per_day_dual_guard(
        self,
        _mock_day: MagicMock,
        mock_funds: MagicMock,
        mock_quotes: MagicMock,
        _mock_export: MagicMock,
        _mock_trades: MagicMock,
        mock_load_state: MagicMock,
        mock_has_notion: MagicMock,
        mock_sync: MagicMock,
        mock_bark: MagicMock,
        mock_save: MagicMock,
    ) -> None:
        fake_now = datetime(2026, 12, 25, 14, 35, tzinfo=CST)
        mock_funds.return_value = [
            {
                "page_id": "p1",
                "fund_code": "022459",
                "fund_name": "中证A500",
                "asset_layer": "股票层",
                "role": "A股宽基",
                "shares": 1000.0,
                "target_ratio": 1.0,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
                "monthly_dca": 1000.0,
            }
        ]
        mock_quotes.return_value = {
            "022459": {"est_nav": 1.0, "est_rate": 0.2, "gztime": "2026-12-25 14:34:00", "is_domestic_live": True}
        }

        class FrozenDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return fake_now

        # 1) 本地状态命中防重 -> 跳过，不查 Notion
        mock_load_state.return_value = {"decision_summary": {"date": "2026-12-25", "time": "14:35:00", "level": "passive"}}
        mock_has_notion.return_value = False
        with patch("fund_intraday_alert.datetime", FrozenDateTime), patch("fund_intraday_alert.FORCE_DECISION_SUMMARY", False):
            main()
        mock_has_notion.assert_not_called()
        mock_sync.assert_not_called()
        mock_bark.assert_not_called()

        # 2) 冷缓存（无本地状态），Notion 已有当日记录 -> 跳过
        mock_load_state.return_value = {}
        mock_has_notion.return_value = True
        with patch("fund_intraday_alert.datetime", FrozenDateTime), patch("fund_intraday_alert.FORCE_DECISION_SUMMARY", False):
            main()
        mock_has_notion.assert_called_once_with("2026-12-25")
        mock_sync.assert_not_called()
        mock_bark.assert_not_called()

        # 3) 双层防重均未命中 -> 写入 Notion 并推送 passive Bark，记录状态
        mock_load_state.return_value = {}
        mock_has_notion.return_value = False
        with patch("fund_intraday_alert.datetime", FrozenDateTime), patch("fund_intraday_alert.FORCE_DECISION_SUMMARY", False):
            main()
        mock_sync.assert_called_once()
        mock_bark.assert_called_once()
        self.assertEqual(mock_bark.call_args[1]["level"], "passive")
        self.assertEqual(mock_bark.call_args[1]["group"], "基金截单决策")
        saved_state = mock_save.call_args[0][0]
        self.assertEqual(saved_state["decision_summary"]["date"], "2026-12-25")

    def test_shorten_fund_name_variants(self) -> None:
        cases = {
            "天弘纳斯达克100指数发起(QDII)D": "天弘纳指100D",
            "南方标普红利低波50ETF联接A": "南方标普红利50A",
            "易方达恒生港股通红利低波动ETF联接A": "易方达港股通红利A",
            "华夏纯债债券A": "华夏纯债A",
            "南方中证银行ETF发起联接A": "南方中证银行A",
            "易方达中证A500ETF联接A": "易方达中证A500A",
            "国泰纳斯达克100指数(QDII)": "国泰纳指100",
            "平安中证卫星产业ETF联接C": "平安中证卫星产业C",
        }
        for raw, expected in cases.items():
            self.assertEqual(shorten_fund_name(raw), expected, msg=raw)

    def test_parse_daily_limit_from_html_and_defaults(self) -> None:
        html_10 = "<div>交易状态：限大额（单日累计购买上限10.00元）&nbsp;开放赎回 购买手续费：1.20%</div>"
        self.assertEqual(parse_daily_limit_from_html(html_10, code="016452"), 10.0)

        html_wan = "<div>交易状态：限大额（单日累计购买上限1.5万元）开放赎回 成立日期：2020</div>"
        self.assertEqual(parse_daily_limit_from_html(html_wan, code="008163"), 15000.0)

        html_open = "<div>交易状态：开放申购 开放赎回 购买手续费：0.12%</div>"
        self.assertIsNone(parse_daily_limit_from_html(html_open, code="022459"))

        # 支付宝专享 D 类 022525：东财页面可能提示暂停，仍回退默认 ¥100 兜底
        html_d = "<div>交易状态：限大额 暂停申购 开放赎回 购买手续费：--</div>"
        self.assertEqual(parse_daily_limit_from_html(html_d, code="022525"), 100.0)
        # 普通暂停申购基金返回 0.0
        self.assertEqual(parse_daily_limit_from_html(html_d, code="999999"), 0.0)

    def test_daily_purchase_limit_caps_and_deducts_today_buy(self) -> None:
        today = date(2026, 12, 25)
        now = datetime(2026, 12, 25, 14, 35, tzinfo=CST)
        funds = [
            {
                "page_id": "p-qdii",
                "fund_code": "022525",
                "fund_name": "天弘纳斯达克100指数发起(QDII)D",
                "asset_layer": "股票层",
                "role": "美股科技",
                "shares": 100.0,
                "target_ratio": 0.50,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
                "monthly_dca": 0.0,
                "daily_limit": None,
            },
            {
                "page_id": "p-bond",
                "fund_code": "000015",
                "fund_name": "华夏纯债债券A",
                "asset_layer": "债券层",
                "role": "稳定收益",
                "shares": 3000.0,
                "target_ratio": 0.50,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
                "monthly_dca": 0.0,
                "daily_limit": None,
            },
        ]
        # 1) 默认 ¥100 限额封顶
        ev = evaluate_intraday_portfolio(funds, {})
        summary = build_intraday_decision_summary(ev, now, daily_limits={})
        buy_action = next(a for a in summary["actions"] if a["fund_code"] == "022525")
        self.assertEqual(buy_action["amount"], 100.0)
        self.assertTrue(buy_action["capped"])
        self.assertEqual(buy_action["text"], "🟢 买入｜天弘纳指100D (022525)｜买 ¥100（今日限额）")

        # 2) 当日已买 ¥60 -> 剩余额度 ¥40
        trades = [
            self._make_trade_page("p-qdii", "买入", "待确认", "2026-12-25", amount=-60.0, pending_amount=60.0),
        ]
        info = analyze_recent_trades(funds, trades, {}, today)
        self.assertEqual(info["022525"]["today_buy_amount"], 60.0)
        ev2 = evaluate_intraday_portfolio(funds, {}, info)
        sum2 = build_intraday_decision_summary(ev2, now, daily_limits={}, portfolio_trade_meta=info.get("__portfolio__"))
        buy2 = next(a for a in sum2["actions"] if a["fund_code"] == "022525")
        self.assertEqual(buy2["amount"], 40.0)
        self.assertEqual(buy2["text"], "🟢 买入｜天弘纳指100D (022525)｜买 ¥40（今日限额）")

        # 3) 当日已买 ¥100 -> 剩余额度 0，自动跳过买单
        trades_full = [
            self._make_trade_page("p-qdii", "买入", "待确认", "2026-12-25", amount=-100.0, pending_amount=100.0),
        ]
        info_full = analyze_recent_trades(funds, trades_full, {}, today)
        ev3 = evaluate_intraday_portfolio(funds, {}, info_full)
        sum3 = build_intraday_decision_summary(ev3, now, daily_limits={}, portfolio_trade_meta=info_full.get("__portfolio__"))
        self.assertNotIn("022525", {a["fund_code"] for a in sum3["actions"]})

        # 4) Notion「单日限额」覆盖默认值（单桶周预算上限 ¥500 -> 买 ¥500，未撞上单日限额时无限额字样）
        funds[0]["daily_limit"] = 500.0
        ev4 = evaluate_intraday_portfolio(funds, {})
        sum4 = build_intraday_decision_summary(ev4, now, daily_limits={})
        buy4 = next(a for a in sum4["actions"] if a["fund_code"] == "022525")
        self.assertEqual(buy4["amount"], 500.0)
        self.assertEqual(buy4["text"], "🟢 买入｜天弘纳指100D (022525)｜买 ¥500")

        # 5) 提高周预算至 ¥800 时撞上 Notion 单日限额 ¥500 -> 标记（今日限额）
        sum5 = build_intraday_decision_summary(ev4, now, daily_limits={}, weekly_budget=800.0)
        buy5 = next(a for a in sum5["actions"] if a["fund_code"] == "022525")
        self.assertEqual(buy5["amount"], 500.0)
        self.assertEqual(buy5["text"], "🟢 买入｜天弘纳指100D (022525)｜买 ¥500（今日限额）")

    def test_monthly_and_weekly_budget_pacing_no_crumbs(self) -> None:
        # 2026-12-22 为周二（本周一为 2026-12-21）
        now_mon = datetime(2026, 12, 21, 14, 35, tzinfo=CST)
        now_tue = datetime(2026, 12, 22, 14, 35, tzinfo=CST)
        now_wed = datetime(2026, 12, 23, 14, 35, tzinfo=CST)
        funds = [
            {
                "page_id": "p-ndx",
                "fund_code": "022525",
                "fund_name": "天弘纳斯达克100指数发起(QDII)D",
                "asset_layer": "股票层",
                "role": "美股科技",
                "shares": 100.0,
                "target_ratio": 0.30,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
                "daily_limit": None,
            },
            {
                "page_id": "p-sp",
                "fund_code": "008163",
                "fund_name": "南方标普红利低波50ETF联接A",
                "asset_layer": "股票层",
                "role": "A股红利",
                "shares": 100.0,
                "target_ratio": 0.30,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
                "daily_limit": None,
            },
            {
                "page_id": "p-bond",
                "fund_code": "000015",
                "fund_name": "华夏纯债债券A",
                "asset_layer": "债券层",
                "role": "稳定收益",
                "shares": 4800.0,
                "target_ratio": 0.40,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
                "daily_limit": None,
            },
        ]
        # 周一（本周/本月均已买 0）：两个等缺口低配桶各分 ¥250，022525 受限于 ¥100，008163 一次性买 ¥250
        ev_mon = evaluate_intraday_portfolio(funds, {})
        sum_mon = build_intraday_decision_summary(ev_mon, now_mon, daily_limits={})
        by_mon = {a["fund_code"]: a for a in sum_mon["actions"]}
        self.assertEqual(by_mon["022525"]["text"], "🟢 买入｜天弘纳指100D (022525)｜买 ¥100（今日限额）")
        self.assertEqual(by_mon["008163"]["text"], "🟢 买入｜南方标普红利50A (008163)｜买 ¥250")

        # 周二（008163 周一已买 ¥250，022525 已买 ¥100）：008163 跳过（不碎买），022525 续买 ¥100
        trades_tue = [
            self._make_trade_page("p-sp", "买入", "已确认", "2026-12-21", amount=-250.0),
            self._make_trade_page("p-ndx", "买入", "已确认", "2026-12-21", amount=-100.0),
        ]
        info_tue = analyze_recent_trades(funds, trades_tue, {}, now_tue.date())
        ev_tue = evaluate_intraday_portfolio(funds, {}, info_tue)
        sum_tue = build_intraday_decision_summary(
            ev_tue, now_tue, daily_limits={}, portfolio_trade_meta=info_tue.get("__portfolio__")
        )
        by_tue = {a["fund_code"]: a for a in sum_tue["actions"]}
        self.assertNotIn("008163", by_tue)
        self.assertEqual(by_tue["022525"]["text"], "🟢 买入｜天弘纳指100D (022525)｜买 ¥100（今日限额）")

        # 周三（022525 本周已买 ¥200，剩余 ¥50）：补完最后 ¥50（未触及单日 ¥100 限额）
        trades_wed = trades_tue + [
            self._make_trade_page("p-ndx", "买入", "已确认", "2026-12-22", amount=-100.0),
        ]
        info_wed = analyze_recent_trades(funds, trades_wed, {}, now_wed.date())
        ev_wed = evaluate_intraday_portfolio(funds, {}, info_wed)
        sum_wed = build_intraday_decision_summary(
            ev_wed, now_wed, daily_limits={}, portfolio_trade_meta=info_wed.get("__portfolio__")
        )
        by_wed = {a["fund_code"]: a for a in sum_wed["actions"]}
        self.assertEqual(by_wed["022525"]["text"], "🟢 买入｜天弘纳指100D (022525)｜买 ¥50")

    def test_monthly_budget_cap_counts_unlisted_funds_and_stops(self) -> None:
        now = datetime(2026, 12, 25, 14, 35, tzinfo=CST)
        funds = [
            {
                "page_id": "p-sp",
                "fund_code": "008163",
                "fund_name": "南方标普红利低波50ETF联接A",
                "asset_layer": "股票层",
                "role": "A股红利",
                "shares": 100.0,
                "target_ratio": 0.50,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
            },
            {
                "page_id": "p-bond",
                "fund_code": "000015",
                "fund_name": "华夏纯债债券A",
                "asset_layer": "债券层",
                "role": "稳定收益",
                "shares": 4000.0,
                "target_ratio": 0.50,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
            },
        ]
        # 包含不在活跃列表里的历史基金（p-cleared）本月已买 ¥1,850 + 活跃 ¥150 = ¥2,000 -> 额度已满停买
        trades = [
            self._make_trade_page("p-cleared", "买入", "已确认", "2026-12-03", amount=-1850.0),
            self._make_trade_page("p-sp", "买入", "已确认", "2026-12-10", amount=-150.0),
        ]
        info = analyze_recent_trades(funds, trades, {}, now.date())
        self.assertEqual(info["__portfolio__"]["total_month_bought"], 2000.0)
        ev = evaluate_intraday_portfolio(funds, {}, info)
        summary = build_intraday_decision_summary(
            ev, now, daily_limits={}, portfolio_trade_meta=info.get("__portfolio__")
        )
        self.assertFalse(summary["has_action"])
        self.assertEqual(summary["level"], "passive")
        self.assertEqual(summary["title"], "【14:35巡检】今日无操作（本月额度已满）")
        self.assertIn("本月已投 ¥2,000/¥2,000", summary["bark_body"])

    def test_rebalance_sell_skips_when_fully_locked_in_7d_window(self) -> None:
        now = datetime(2026, 12, 25, 14, 35, tzinfo=CST)
        funds = [
            {
                "page_id": "p-a",
                "fund_code": "008163",
                "fund_name": "南方标普红利低波50ETF联接A",
                "asset_layer": "股票层",
                "role": "A股红利",
                "shares": 6000.0,
                "target_ratio": 0.50,
                "has_target": True,
                "prev_nav": 2.0,
                "valuation_signal": "高估",
            },
            {
                "page_id": "p-b",
                "fund_code": "000015",
                "fund_name": "华夏纯债债券A",
                "asset_layer": "债券层",
                "role": "稳定收益",
                "shares": 4000.0,
                "target_ratio": 0.50,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "正常",
            },
        ]
        # 全部份额锁定，penalty_free_shares = 0 -> 即使在方案 B 下也不得生成卖单
        ev = evaluate_intraday_portfolio(
            funds,
            {},
            {"008163": {"locked_confirmed_shares": 6000.0, "penalty_free_shares": 0.0}},
            allow_core_sell=True,
        )
        summary = build_intraday_decision_summary(ev, now, daily_limits={})
        self.assertNotIn("008163", {a["fund_code"] for a in summary["actions"]})

    @patch("fund_intraday_alert.save_state")
    @patch("fund_intraday_alert.send_bark_alert", return_value=True)
    @patch("fund_intraday_alert.load_state", return_value={})
    @patch("fund_intraday_alert.fetch_recent_trades")
    @patch("fund_intraday_alert.export_quotes_snapshot")
    @patch("fund_intraday_alert.fetch_realtime_quotes")
    @patch("fund_intraday_alert.get_notion_funds")
    @patch("fund_intraday_alert.is_cn_trade_day", return_value=True)
    def test_main_mutes_satellite_exit_down_and_locked_up_alerts(
        self,
        _mock_day: MagicMock,
        mock_funds: MagicMock,
        mock_quotes: MagicMock,
        _mock_export: MagicMock,
        mock_trades: MagicMock,
        _mock_load: MagicMock,
        mock_bark: MagicMock,
        _mock_save: MagicMock,
    ) -> None:
        fake_now = datetime(2026, 12, 25, 13, 30, tzinfo=CST)

        class FrozenDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return fake_now

        mock_funds.return_value = [
            {
                "page_id": "p-sat-down",
                "fund_code": "025491",
                "fund_name": "平安中证卫星产业ETF联接C",
                "asset_layer": "股票层",
                "role": "卫星清退",
                "shares": 500.0,
                "target_ratio": 0.0,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "暂无",
            },
            {
                "page_id": "p-sat-lock",
                "fund_code": "018463",
                "fund_name": "德邦稳盈增长灵活配置混合C",
                "asset_layer": "股票层",
                "role": "卫星清退",
                "shares": 500.0,
                "target_ratio": 0.0,
                "has_target": True,
                "prev_nav": 1.0,
                "valuation_signal": "暂无",
            },
        ]
        mock_quotes.return_value = {
            "025491": {"est_nav": 1.0, "est_rate": -1.8, "gztime": "2026-12-25 13:29:00", "is_domestic_live": True},
            "018463": {"est_nav": 1.0, "est_rate": 2.2, "gztime": "2026-12-25 13:29:00", "is_domestic_live": True},
        }
        # 018463 全部 500 份在 7 天锁定期内
        mock_trades.return_value = [
            self._make_trade_page("p-sat-lock", "买入", "已确认", "2026-12-23", amount=-500.0, share_delta=500.0, confirm_date="2026-12-24"),
        ]
        with patch("fund_intraday_alert.datetime", FrozenDateTime), patch("fund_intraday_alert.FORCE_DECISION_SUMMARY", False):
            main()
        mock_bark.assert_not_called()


if __name__ == "__main__":
    unittest.main()
