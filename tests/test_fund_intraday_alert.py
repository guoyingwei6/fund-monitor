import os
import json
import tempfile
import unittest
from datetime import datetime, date
from unittest.mock import patch, MagicMock

from fund_intraday_alert import (
    CST,
    is_trading_hours,
    is_cn_trade_day,
    is_us_qdii_fund,
    get_notion_funds,
    send_bark_alert,
    load_state,
    save_state,
    export_quotes_snapshot,
    fetch_sina_quotes,
    fetch_target_etf_quotes,
    fetch_realtime_quotes,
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


if __name__ == "__main__":
    unittest.main()
