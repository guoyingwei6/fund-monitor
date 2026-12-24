import unittest
import json
import tempfile
import os
from unittest.mock import patch, MagicMock

from fund_monitor import (
    safe_float,
    fetch_fund_nav,
    calculate_rebalancing,
    valuation_signal,
    sync_parent_page_strategy_callout,
    export_pages_funds,
    PAGES_URL,
    HS300_PE_THRESHOLDS,
    HS300_PB_THRESHOLDS,
)


class FundMonitorTest(unittest.TestCase):
    def test_safe_float(self) -> None:
        self.assertEqual(safe_float("1.234"), 1.234)
        self.assertEqual(safe_float(12.5), 12.5)
        self.assertEqual(safe_float("", default=0.0), 0.0)
        self.assertEqual(safe_float(None, default=0.0), 0.0)
        self.assertEqual(safe_float("invalid", default=0.0), 0.0)

    @patch("fund_monitor.requests.get")
    def test_fetch_fund_nav_with_empty_growth_rate(self, mock_get: MagicMock) -> None:
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.text = 'jQuery({"Data":{"LSJZList":[{"DWJZ":"1.2345","LJJZ":"1.5678","JZZZL":"","FSRQ":"2026-09-11"}]}})'
        mock_get.return_value = mock_resp

        data = fetch_fund_nav("000015")
        self.assertIsNotNone(data)
        self.assertEqual(data["nav"], 1.2345)
        self.assertEqual(data["acc_nav"], 1.5678)
        self.assertEqual(data["change_rate"], 0.0)
        self.assertEqual(data["nav_date"], "2026-09-11")

    def test_calculate_rebalancing_buy_and_sell(self) -> None:
        funds = [
            {
                "fund_code": "000015",
                "fund_name": "华夏纯债",
                "current_value": 3000.0,
                "target_pct": 0.40,
            },
            {
                "fund_code": "022459",
                "fund_name": "中证A500",
                "current_value": 7000.0,
                "target_pct": 0.60,
            },
        ]
        total_value = 10000.0
        results = calculate_rebalancing(funds, total_value)

        self.assertEqual(len(results), 2)
        self.assertEqual(results[0]["suggestion"], "建议买入")
        self.assertAlmostEqual(results[0]["deviation"], -0.10)
        self.assertAlmostEqual(results[0]["rebalance_amount"], -1000.0)

        self.assertEqual(results[1]["suggestion"], "建议卖出")
        self.assertAlmostEqual(results[1]["deviation"], 0.10)
        self.assertAlmostEqual(results[1]["rebalance_amount"], 1000.0)

    def test_calculate_rebalancing_hold(self) -> None:
        funds = [
            {
                "fund_code": "000015",
                "fund_name": "华夏纯债",
                "current_value": 4020.0,
                "target_pct": 0.40,
            },
        ]
        results = calculate_rebalancing(funds, 10000.0)
        self.assertEqual(results[0]["suggestion"], "持有")

    def test_valuation_signal(self) -> None:
        sig_low = valuation_signal(10.0, 1.0, HS300_PE_THRESHOLDS, HS300_PB_THRESHOLDS)
        self.assertEqual(sig_low, "低估")

        sig_mid = valuation_signal(15.0, 1.5, HS300_PE_THRESHOLDS, HS300_PB_THRESHOLDS)
        self.assertEqual(sig_mid, "正常")

        sig_high = valuation_signal(22.0, 2.2, HS300_PE_THRESHOLDS, HS300_PB_THRESHOLDS)
        self.assertEqual(sig_high, "高估")

    def test_default_strategy_description_includes_pages_url(self) -> None:
        from fund_monitor import DEFAULT_STRATEGY_DESCRIPTION, PAGES_URL
        self.assertIn("盘中估值看板", DEFAULT_STRATEGY_DESCRIPTION)
        self.assertIn(PAGES_URL, DEFAULT_STRATEGY_DESCRIPTION)

    @patch("fund_monitor.requests.patch")
    @patch("fund_monitor.requests.get")
    def test_sync_parent_page_creates_embed_block_when_missing(
        self, mock_get: MagicMock, mock_patch: MagicMock
    ) -> None:
        db_resp = MagicMock(status_code=200)
        db_resp.json.return_value = {"parent": {"page_id": "parent_page_001"}}

        children_resp = MagicMock(status_code=200)
        children_resp.json.return_value = {
            "results": [
                {
                    "id": "block_desc_001",
                    "type": "paragraph",
                    "paragraph": {"rich_text": [{"plain_text": "🎯 长期投资配置方案："}]},
                }
            ]
        }
        mock_get.side_effect = [db_resp, children_resp]

        patch_resp = MagicMock(status_code=200)
        patch_resp.json.return_value = {"results": [{"id": "new_block_id"}]}
        mock_patch.return_value = patch_resp

        sync_parent_page_strategy_callout("更新后的策略说明")

        # 应该调用两次 patch：一次更新说明，一次创建 embed 预览块
        self.assertEqual(mock_patch.call_count, 2)
        embed_call_args = mock_patch.call_args_list[1]
        json_body = embed_call_args.kwargs.get("json", {})
        self.assertIn("children", json_body)
        self.assertEqual(json_body["children"][0]["type"], "embed")
        self.assertEqual(json_body["children"][0]["embed"]["url"], PAGES_URL)
        self.assertEqual(json_body.get("after"), "block_desc_001")

    @patch("fund_monitor.requests.patch")
    @patch("fund_monitor.requests.get")
    def test_sync_parent_page_skips_embed_when_already_exists(
        self, mock_get: MagicMock, mock_patch: MagicMock
    ) -> None:
        db_resp = MagicMock(status_code=200)
        db_resp.json.return_value = {"parent": {"page_id": "parent_page_001"}}

        children_resp = MagicMock(status_code=200)
        children_resp.json.return_value = {
            "results": [
                {
                    "id": "block_desc_001",
                    "type": "paragraph",
                    "paragraph": {"rich_text": [{"plain_text": "🎯 长期投资配置方案："}]},
                },
                {
                    "id": "block_embed_001",
                    "type": "embed",
                    "embed": {"url": PAGES_URL},
                },
            ]
        }
        mock_get.side_effect = [db_resp, children_resp]

        patch_resp = MagicMock(status_code=200)
        mock_patch.return_value = patch_resp

        sync_parent_page_strategy_callout("更新后的策略说明")

        # 已存在 embed 块时，只更新说明，不重复创建 embed
        self.assertEqual(mock_patch.call_count, 1)

    def test_export_pages_funds(self) -> None:
        funds = [
            {"fund_code": "000015", "fund_name": "华夏纯债", "asset_layer": "债券层"},
            {"fund_code": "022459", "fund_name": "易方达A500", "asset_layer": "股票层"},
            {"fund_code": "016452", "fund_name": "南方纳斯达克100(QDII)", "asset_layer": "股票层"},
            {"fund_code": "", "fund_name": "无效基金", "asset_layer": "现金"},
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            out_path = os.path.join(tmpdir, "funds.json")
            res = export_pages_funds(funds, output_path=out_path)
            self.assertEqual(res, out_path)
            self.assertTrue(os.path.exists(out_path))

            with open(out_path, "r", encoding="utf-8") as f:
                data = json.load(f)

            self.assertEqual(data["source"], "notion")
            self.assertIn("updated_at", data)
            items = data["funds"]
            self.assertEqual(len(items), 3)  # 空代码已被安全过滤

            # 债券层默认 0.5%
            self.assertEqual(items[0]["code"], "000015")
            self.assertEqual(items[0]["upPct"], 0.5)
            self.assertEqual(items[0]["source"], "notion")

            # 普通股票层默认 1.5%
            self.assertEqual(items[1]["code"], "022459")
            self.assertEqual(items[1]["upPct"], 1.5)

            # QDII 默认 2.0%
            self.assertEqual(items[2]["code"], "016452")
            self.assertEqual(items[2]["upPct"], 2.0)

    def test_calculate_rebalancing_shared_bucket_frozen_and_active(self) -> None:
        from fund_monitor import apply_dca_suggestions

        funds = [
            {
                "fund_code": "000015",
                "fund_name": "华夏纯债债券A",
                "asset_layer": "债券层",
                "role": "稳定收益",
                "current_value": 2481.0,
                "target_pct": 0.40,
                "has_target": True,
            },
            {
                "fund_code": "022459",
                "fund_name": "易方达中证A500ETF联接A",
                "asset_layer": "股票层",
                "role": "中国成长",
                "current_value": 1003.0,
                "target_pct": 0.20,
                "has_target": True,
            },
            {
                "fund_code": "021457",
                "fund_name": "易方达恒生港股通红利低波动ETF联接A",
                "asset_layer": "股票层",
                "role": "防御+分红",
                "current_value": 2508.0,
                "target_pct": 0.20,
                "has_target": True,
            },
            {
                "fund_code": "016452",
                "fund_name": "南方纳斯达克100指数A",
                "asset_layer": "股票层",
                "role": "美股科技",
                "current_value": 848.0,
                "target_pct": 0.0,
                "has_target": True,
            },
            {
                "fund_code": "019736",
                "fund_name": "宝盈纳斯达克100指数发起(QDII)A",
                "asset_layer": "股票层",
                "role": "美股科技",
                "current_value": 0.0,
                "target_pct": 0.20,
                "has_target": True,
            },
        ]
        results = calculate_rebalancing(funds, 6840.0)
        results = apply_dca_suggestions(
            results, 12.69, 1.34, 21.48, 1.89, nasdaq_signal="正常"
        )
        by_code = {f["fund_code"]: f for f in results}

        self.assertEqual(by_code["016452"]["suggestion"], "持有")
        self.assertEqual(by_code["016452"]["rebalance_amount"], 0.0)
        self.assertEqual(by_code["016452"]["dca_suggestion"], "暂停")

        self.assertEqual(by_code["019736"]["suggestion"], "建议买入")
        self.assertAlmostEqual(by_code["019736"]["rebalance_amount"], -520.0, places=2)
        self.assertEqual(by_code["019736"]["dca_suggestion"], "150%")

    def test_calculate_rebalancing_shared_bucket_on_target(self) -> None:
        funds = [
            {
                "fund_code": "016452",
                "fund_name": "南方纳斯达克100指数A",
                "role": "美股科技",
                "current_value": 1600.0,
                "target_pct": 0.10,
                "has_target": True,
            },
            {
                "fund_code": "019736",
                "fund_name": "宝盈纳斯达克100指数A",
                "role": "美股科技",
                "current_value": 300.0,
                "target_pct": 0.10,
                "has_target": True,
            },
        ]
        results = calculate_rebalancing(funds, 10000.0)
        self.assertEqual(results[0]["suggestion"], "持有")
        self.assertEqual(results[1]["suggestion"], "持有")

    def test_calculate_rebalancing_explicit_zero_vs_unconfigured(self) -> None:
        from fund_monitor import apply_dca_suggestions

        funds = [
            {
                "fund_code": "111111",
                "fund_name": "某行业主动基金",
                "asset_layer": "股票层",
                "role": "卫星清退",
                "current_value": 800.0,
                "target_pct": 0.0,
                "has_target": True,
            },
            {
                "fund_code": "222222",
                "fund_name": "未配置基金",
                "asset_layer": "股票层",
                "role": "",
                "current_value": 800.0,
                "target_pct": 0.0,
                "has_target": False,
            },
        ]
        results = calculate_rebalancing(funds, 10000.0)
        results = apply_dca_suggestions(results, 12.69, 1.34, 21.48, 1.89)

        self.assertEqual(results[0]["suggestion"], "建议卖出")
        self.assertAlmostEqual(results[0]["rebalance_amount"], 800.0)
        self.assertEqual(results[0]["dca_suggestion"], "暂停")

        self.assertEqual(results[1]["suggestion"], "待确认")
        self.assertEqual(results[1]["rebalance_amount"], 0)

    def test_calculate_rebalancing_small_satellite_exit_marked_sell(self) -> None:
        from fund_monitor import apply_dca_suggestions

        funds = [
            {
                "fund_code": "018463",
                "fund_name": "小额卫星清退基金",
                "asset_layer": "股票层",
                "role": "卫星清退",
                "current_value": 200.0,
                "target_pct": 0.0,
                "has_target": True,
            },
            {
                "fund_code": "002611",
                "fund_name": "已清零卫星基金",
                "asset_layer": "股票层",
                "role": "卫星清退",
                "current_value": 0.0,
                "target_pct": 0.0,
                "has_target": True,
            },
        ]
        results = calculate_rebalancing(funds, 10000.0)
        results = apply_dca_suggestions(results, 12.69, 1.34, 21.48, 1.89)

        self.assertEqual(results[0]["suggestion"], "建议卖出")
        self.assertAlmostEqual(results[0]["rebalance_amount"], 200.0)
        self.assertEqual(results[0]["dca_suggestion"], "暂停")

        self.assertEqual(results[1]["suggestion"], "持有")
        self.assertAlmostEqual(results[1]["rebalance_amount"], 0.0)
        self.assertEqual(results[1]["dca_suggestion"], "暂停")

    def test_fund_valuation_signal_sp500(self) -> None:
        from fund_monitor import fund_valuation_signal

        fund = {"fund_name": "大成标普500等权重指数(QDII)A人民币", "asset_layer": "股票层"}
        self.assertEqual(
            fund_valuation_signal(
                fund, 12.69, 1.34, 21.48, 1.89, nasdaq_signal="高估", sp500_signal="正常"
            ),
            "正常",
        )
        self.assertEqual(
            fund_valuation_signal(
                fund, 12.69, 1.34, 21.48, 1.89, nasdaq_signal="高估", sp500_signal="暂无"
            ),
            "高估",
        )
        # 南方标普红利低波50 为 A 股红利策略，应使用沪深300 估值而非美股标普或港股恒生
        a_share_sp_div = {"fund_name": "南方标普红利低波50ETF联接A", "asset_layer": "股票层"}
        self.assertEqual(
            fund_valuation_signal(
                a_share_sp_div,
                12.69,
                1.34,
                21.48,
                1.89,
                hsi_signal="低估",
                nasdaq_signal="高估",
                sp500_signal="高估",
            ),
            "正常",
        )
        hk_div = {"fund_name": "易方达恒生港股通红利低波动ETF联接A", "asset_layer": "股票层"}
        self.assertEqual(
            fund_valuation_signal(
                hk_div,
                12.69,
                1.34,
                21.48,
                1.89,
                hsi_signal="低估",
                nasdaq_signal="高估",
                sp500_signal="高估",
            ),
            "低估",
        )

    @patch("fund_monitor.requests.patch")
    @patch("fund_monitor.requests.get")
    def test_sync_parent_page_prefers_market_callout_marker(
        self, mock_get: MagicMock, mock_patch: MagicMock
    ) -> None:
        db_resp = MagicMock(status_code=200)
        db_resp.json.return_value = {"parent": {"page_id": "parent_page_001"}}

        children_resp = MagicMock(status_code=200)
        children_resp.json.return_value = {
            "results": [
                {
                    "id": "block_marker_001",
                    "type": "paragraph",
                    "paragraph": {
                        "rich_text": [{"plain_text": "🎯 长期投资配置方案：\n<!-- MARKET_CALLOUT -->\n📊 市场温度"}]
                    },
                },
                {
                    "id": "block_downstream_002",
                    "type": "callout",
                    "callout": {"rich_text": [{"plain_text": "另一段提到市场温度与长期投资配置方案"}]},
                },
                {
                    "id": "block_embed_001",
                    "type": "embed",
                    "embed": {"url": PAGES_URL},
                },
            ]
        }
        mock_get.side_effect = [db_resp, children_resp]
        mock_patch.return_value = MagicMock(status_code=200)

        sync_parent_page_strategy_callout("新内容")
        self.assertEqual(mock_patch.call_count, 1)
        patched_url = mock_patch.call_args[0][0]
        self.assertTrue(patched_url.endswith("/block_marker_001"))


if __name__ == "__main__":
    unittest.main()
