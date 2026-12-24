import unittest
from unittest.mock import MagicMock, patch

from fund_lookup import (
    fetch_fund_profile,
    fetch_quotes,
    parse_sina_intraday_quote,
    parse_tencent_fund_quote,
    parse_trade_status_html,
    parse_tracking_error_html,
    search_funds,
)


class FundLookupTest(unittest.TestCase):
    def test_parse_tencent_fund_quote(self) -> None:
        raw = (
            'v_jj016452="016452~南方纳斯达克100指数(QDII)A~0.0000~0.0000~~'
            '2.1212~2.1212~-1.3120~2026-12-22~";\n'
            'v_jj022459="022459~易方达中证A500ETF联接A~1.0700~0.0000~~'
            '1.0632~1.0632~-0.9226~2026-12-23~";'
        )
        quotes = parse_tencent_fund_quote(raw)
        self.assertIn("016452", quotes)
        self.assertEqual(quotes["016452"]["nav"], 2.1212)
        self.assertEqual(quotes["016452"]["change_rate"], -1.312)
        self.assertEqual(quotes["016452"]["nav_date"], "2026-12-22")
        self.assertIsNone(quotes["016452"]["est_nav"])
        self.assertEqual(quotes["016452"]["source"], "tencent")
        self.assertEqual(quotes["022459"]["est_nav"], 1.07)

    def test_parse_sina_intraday_quote(self) -> None:
        raw = (
            'var hq_str_fu_018463='
            '"德邦稳盈增长灵活配置混合C,11:31:00,0.8163,0.7877,0.7877,0.0286,3.6358,2026-12-24";'
        )
        quotes = parse_sina_intraday_quote(raw)
        self.assertIn("018463", quotes)
        self.assertEqual(quotes["018463"]["est_nav"], 0.8163)
        self.assertEqual(quotes["018463"]["est_rate"], 3.6358)
        self.assertEqual(quotes["018463"]["gztime"], "2026-12-24 11:31:00")
        self.assertEqual(quotes["018463"]["source"], "sina")

    def test_parse_trade_status_and_tracking_error_html(self) -> None:
        page_html = "<div>交易状态：限大额（单日累计购买上限10.00元）&nbsp;开放赎回 购买手续费：1.20%</div>"
        self.assertEqual(
            parse_trade_status_html(page_html),
            "限大额（单日累计购买上限10.00元） 开放赎回",
        )
        ts_html = "<table><tr><td>跟踪误差</td><td>1.52%</td><td>2.38%</td></tr></table>"
        self.assertEqual(parse_tracking_error_html(ts_html), "1.52%")

    @patch("fund_lookup.requests.get")
    def test_search_funds_filters_category_700(self, mock_get: MagicMock) -> None:
        resp = MagicMock()
        resp.json.return_value = {
            "Datas": [
                {"CATEGORY": 999, "CODE": "000001", "NAME": "非基金"},
                {
                    "CATEGORY": 700,
                    "CODE": "019736",
                    "NAME": "宝盈纳斯达克100指数发起(QDII)A人民币",
                    "FundBaseInfo": {
                        "SHORTNAME": "宝盈纳斯达克100指数发起(QDII)A人民币",
                        "JJGS": "宝盈基金",
                        "DWJZ": "1.2345",
                        "FSRQ": "2026-12-22",
                    },
                },
            ]
        }
        mock_get.return_value = resp

        items = search_funds("纳斯达克100", limit=5)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["code"], "019736")
        self.assertEqual(items[0]["company"], "宝盈基金")
        self.assertEqual(items[0]["nav"], 1.2345)

    @patch("fund_lookup.requests.get")
    def test_fetch_quotes_falls_back_to_tencent(self, mock_get: MagicMock) -> None:
        tx_resp = MagicMock()
        tx_resp.text = (
            'v_jj019736="019736~宝盈纳斯达克100~0.0000~0.0000~~'
            '1.5000~1.5000~0.4500~2026-12-22~";'
        )
        mock_get.side_effect = [Exception("eastmoney down"), tx_resp]

        quotes = fetch_quotes(["019736"])
        self.assertIn("019736", quotes)
        self.assertEqual(quotes["019736"]["source"], "tencent")
        self.assertEqual(quotes["019736"]["nav"], 1.5)

    @patch("fund_lookup.requests.get")
    def test_fetch_fund_profile_sums_fees_and_extracts_limit(self, mock_get: MagicMock) -> None:
        detail_resp = MagicMock()
        detail_resp.json.return_value = {
            "Datas": {
                "SHORTNAME": "宝盈纳斯达克100指数发起(QDII)A人民币",
                "FTYPE": "指数型-海外股票",
                "MGREXP": "0.50%",
                "TRUSTEXP": "0.15%",
                "SALESEXP": "0.00%",
                "ENDNAV": "1446000000",
                "ESTABDATE": "2024-03-22",
                "BENCH": "纳斯达克100指数收益率*95%+活期*5%",
            }
        }
        page_resp = MagicMock()
        page_resp.text = "交易状态：限大额 ( 单日累计购买上限10.00元 ) 开放赎回 购买手续费：1.20%"
        ts_resp = MagicMock()
        ts_resp.text = "<td>跟踪误差</td><td>1.18%</td>"
        gg_resp = MagicMock()
        gg_resp.text = 'j({"Data":[{"PUBLISHDATE":"2026-09-24T00:00:00","TITLE":"调整大额申购限制公告"}]})'

        mock_get.side_effect = [detail_resp, page_resp, ts_resp, gg_resp]

        profile = fetch_fund_profile("019736")
        self.assertEqual(profile["annual_fee_pct"], 0.65)
        self.assertEqual(profile["size_yi"], 14.46)
        self.assertIn("10.00元", profile["trade_status"])
        self.assertEqual(profile["tracking_error"], "1.18%")
        self.assertEqual(profile["latest_limit_notice"], "2026-09-24: 调整大额申购限制公告")


if __name__ == "__main__":
    unittest.main()
