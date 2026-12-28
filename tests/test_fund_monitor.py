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
        # 默认方案 A：主线低配建议买入，主线超配仅持有（不赎回）
        results_a = calculate_rebalancing(funds, total_value)
        self.assertEqual(len(results_a), 2)
        self.assertEqual(results_a[0]["suggestion"], "建议买入")
        self.assertAlmostEqual(results_a[0]["deviation"], -0.10)
        self.assertAlmostEqual(results_a[0]["rebalance_amount"], -1000.0)
        self.assertEqual(results_a[1]["suggestion"], "持有")
        self.assertAlmostEqual(results_a[1]["deviation"], 0.10)
        self.assertAlmostEqual(results_a[1]["rebalance_amount"], 1000.0)

        # 方案 B（allow_core_sell=True）：硬超配建议卖出
        results_b = calculate_rebalancing(funds, total_value, allow_core_sell=True)
        self.assertEqual(results_b[1]["suggestion"], "建议卖出")
        self.assertAlmostEqual(results_b[1]["rebalance_amount"], 1000.0)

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

    def test_compute_erp_series_forward_fill_and_skip_invalid_pe(self) -> None:
        from fund_monitor import compute_erp_series

        pe_history = [
            ("2026-01-01", 10.0),   # 早于首个国债日期，应跳过
            ("2026-01-05", 12.5),   # 匹配 2026-01-02 (2.0%) -> 8.0 - 2.0 = 6.0
            ("2026-01-06", 0.0),    # PE=0，应跳过
            ("2026-01-07", -5.0),   # PE<0，应跳过
            ("2026-01-10", 20.0),   # 匹配 2026-01-08 (1.8%) -> 5.0 - 1.8 = 3.2
            ("2026-01-08", 16.0),   # 无序输入，匹配 2026-01-08 (1.8%) -> 6.25 - 1.8 = 4.45
        ]
        bond_history = [
            ("2026-01-08", 1.8),
            ("2026-01-02", 2.0),
        ]

        series = compute_erp_series(pe_history, bond_history)
        self.assertEqual(len(series), 3)
        self.assertEqual([d for d, _ in series], ["2026-01-05", "2026-01-08", "2026-01-10"])
        self.assertAlmostEqual(series[0][1], 6.0, places=6)
        self.assertAlmostEqual(series[1][1], 4.45, places=6)
        self.assertAlmostEqual(series[2][1], 3.2, places=6)

    def test_percentile_valuation_signal_directions_and_min_samples(self) -> None:
        from fund_monitor import percentile_valuation_signal

        # 样本不足 60 条 -> ("暂无", None)
        self.assertEqual(percentile_valuation_signal(list(range(1, 60))), ("暂无", None))

        vals = [float(i) for i in range(1, 101)]
        # higher_is_cheaper=False (PE/PB): 低分位低估，高分位高估
        sig_low, rank_low = percentile_valuation_signal(vals, current=15.0, higher_is_cheaper=False)
        self.assertEqual(sig_low, "低估")
        self.assertAlmostEqual(rank_low, 0.15)

        sig_mid, rank_mid = percentile_valuation_signal(vals, current=50.0, higher_is_cheaper=False)
        self.assertEqual(sig_mid, "正常")
        self.assertAlmostEqual(rank_mid, 0.50)

        sig_high, rank_high = percentile_valuation_signal(vals, current=85.0, higher_is_cheaper=False)
        self.assertEqual(sig_high, "高估")
        self.assertAlmostEqual(rank_high, 0.85)

        # higher_is_cheaper=True (ERP / 国债收益率): 高分位低估，低分位高估
        sig_erp_cheap, rank_erp_cheap = percentile_valuation_signal(
            vals, current=80.0, higher_is_cheaper=True
        )
        self.assertEqual(sig_erp_cheap, "低估")
        self.assertAlmostEqual(rank_erp_cheap, 0.80)

        sig_erp_exp, rank_erp_exp = percentile_valuation_signal(
            vals, current=20.0, higher_is_cheaper=True
        )
        self.assertEqual(sig_erp_exp, "高估")
        self.assertAlmostEqual(rank_erp_exp, 0.20)

        sig_erp_mid, _ = percentile_valuation_signal(vals, current=50.0, higher_is_cheaper=True)
        self.assertEqual(sig_erp_mid, "正常")

    def test_evaluate_ashare_index_temperature_voting_and_fallback(self) -> None:
        from fund_monitor import evaluate_ashare_index_temperature, HS300_PB_THRESHOLDS

        # 构造 60 个样本：PE 处于高分位(高估)、PB 处于低分位(低估)、ERP 处于高分位(低估) -> 三因子投票 低估
        pe_hist = [(f"2025-{(i // 28) + 1:02d}-{(i % 28) + 1:02d}", 10.0 + i * 0.1) for i in range(60)]
        pb_hist = [(f"2025-{(i // 28) + 1:02d}-{(i % 28) + 1:02d}", 2.0 - i * 0.01) for i in range(60)]
        # 国债收益率逐步下降，使得最新 ERP = (1/15.9)*100 - 0.5 ≈ 5.79% 处于高分位(低估)
        bond_hist = [(f"2025-{(i // 28) + 1:02d}-{(i % 28) + 1:02d}", 4.5 - i * 0.068) for i in range(60)]

        temp = evaluate_ashare_index_temperature(
            pe_hist, pb_hist, bond_hist, HS300_PE_THRESHOLDS, HS300_PB_THRESHOLDS
        )
        self.assertEqual(temp["method"], "5年分位")
        self.assertEqual(temp["pe_sig"], "高估")
        self.assertEqual(temp["pb_sig"], "低估")
        self.assertEqual(temp["erp_sig"], "低估")
        self.assertEqual(temp["signal"], "低估")
        self.assertIsNotNone(temp["pe_pct"])
        self.assertIsNotNone(temp["pb_pct"])
        self.assertIsNotNone(temp["erp_pct"])
        self.assertAlmostEqual(temp["erp"], round((1.0 / pe_hist[-1][1]) * 100.0 - bond_hist[-1][1], 2), places=2)

        # 样本不足 60 条 -> 全部回退固定阈值
        short_pe = [("2026-01-01", 11.0), ("2026-01-02", 11.5)]
        short_pb = [("2026-01-01", 1.15), ("2026-01-02", 1.1)]
        short_bond = [("2026-01-01", 2.0), ("2026-01-02", 2.0)]
        # ERP = (1/11.5)*100 - 2.0 = 6.70 >= 5.0 -> 低估
        fb = evaluate_ashare_index_temperature(
            short_pe, short_pb, short_bond, HS300_PE_THRESHOLDS, HS300_PB_THRESHOLDS
        )
        self.assertEqual(fb["method"], "固定阈值回退")
        self.assertEqual(fb["pe_sig"], "低估")
        self.assertEqual(fb["pb_sig"], "低估")
        self.assertEqual(fb["erp_sig"], "低估")
        self.assertEqual(fb["signal"], "低估")
        self.assertIsNone(fb["pe_pct"])
        self.assertIsNone(fb["pb_pct"])
        self.assertIsNone(fb["erp_pct"])

        # 混合样本：PB 达标，PE/ERP 不足 60 条
        mixed = evaluate_ashare_index_temperature(
            short_pe, pb_hist, bond_hist, HS300_PE_THRESHOLDS, HS300_PB_THRESHOLDS
        )
        self.assertEqual(mixed["method"], "混合")
        self.assertIsNotNone(mixed["pb_pct"])
        self.assertIsNone(mixed["pe_pct"])
        self.assertIsNone(mixed["erp_pct"])

    def test_apply_dca_suggestions_wires_hs300_and_a500_signals(self) -> None:
        from fund_monitor import apply_dca_suggestions, fund_valuation_signal

        funds = [
            {
                "fund_code": "008163",
                "fund_name": "南方标普红利低波50ETF联接A",
                "asset_layer": "股票层",
                "deviation": 0.0,
                "target_pct": 0.20,
                "suggestion": "持有",
            },
            {
                "fund_code": "022459",
                "fund_name": "易方达中证A500ETF联接A",
                "asset_layer": "股票层",
                "deviation": 0.0,
                "target_pct": 0.20,
                "suggestion": "持有",
            },
        ]
        # 传入原始 PE/PB 为「正常」，但显式指定 hs300_signal="低估"、a500_signal="高估"
        self.assertEqual(
            fund_valuation_signal(
                funds[0], 15.0, 1.5, 25.0, 2.5, hs300_signal="低估", a500_signal="高估"
            ),
            "低估",
        )
        self.assertEqual(
            fund_valuation_signal(
                funds[1], 15.0, 1.5, 25.0, 2.5, hs300_signal="低估", a500_signal="高估"
            ),
            "高估",
        )

        updated = apply_dca_suggestions(
            funds,
            15.0,
            1.5,
            25.0,
            2.5,
            hs300_signal="低估",
            a500_signal="高估",
        )
        by_code = {f["fund_code"]: f for f in updated}
        self.assertEqual(by_code["008163"]["valuation_signal"], "低估")
        self.assertEqual(by_code["008163"]["dca_suggestion"], "150%")
        self.assertEqual(by_code["022459"]["valuation_signal"], "高估")
        self.assertEqual(by_code["022459"]["dca_suggestion"], "50%")

    def test_tiered_stop_profit_and_overweight_dca_pause(self) -> None:
        from fund_monitor import dca_suggestion

        # 所有估值状态下，只要偏离 >= +5% 都必须暂停定投
        for val in ("低估", "正常", "高估", "暂无"):
            self.assertEqual(dca_suggestion(val, 0.05, 0.20, "持有"), "暂停")
            self.assertEqual(dca_suggestion(val, 0.065, 0.20, "持有"), "暂停")
            self.assertEqual(dca_suggestion(val, 0.09, 0.20, "建议卖出"), "暂停")

        # 独立基金：+6% 非高估 -> 持有 + 暂停；+6% 高估 -> 建议卖出 + 暂停；>=+8% 低估 -> 建议卖出 + 暂停
        standalone_cases = [
            {
                "fund_code": "A",
                "fund_name": "软超配正常",
                "current_value": 2600.0,
                "target_pct": 0.20,
                "has_target": True,
                "valuation_signal": "正常",
            },
            {
                "fund_code": "B",
                "fund_name": "软超配低估",
                "current_value": 2600.0,
                "target_pct": 0.20,
                "has_target": True,
                "valuation_signal": "低估",
            },
            {
                "fund_code": "C",
                "fund_name": "软超配高估",
                "current_value": 2600.0,
                "target_pct": 0.20,
                "has_target": True,
                "valuation_signal": "高估",
            },
            {
                "fund_code": "D",
                "fund_name": "硬超配边界0.08",
                "current_value": 4800.0,  # 0.48 - 0.40 在 IEEE-754 为 0.07999999999999996
                "target_pct": 0.40,
                "has_target": True,
                "valuation_signal": "低估",
            },
        ]
        # 默认方案 A：A/B/C/D 全部保持「持有」且定投「暂停」（不主动赎回主线）
        res_a = calculate_rebalancing(standalone_cases, 10000.0)
        for item in res_a:
            self.assertEqual(item["suggestion"], "持有")
            self.assertEqual(
                dca_suggestion(item["valuation_signal"], item["deviation"], item["target_pct"], item["suggestion"]),
                "暂停",
            )

        # 方案 B（allow_core_sell=True）：分层止盈规则生效
        res = calculate_rebalancing(standalone_cases, 10000.0, allow_core_sell=True)
        by_code = {f["fund_code"]: f for f in res}
        for code in ("A", "B"):
            self.assertEqual(by_code[code]["suggestion"], "持有")
            self.assertEqual(
                dca_suggestion(
                    by_code[code]["valuation_signal"],
                    by_code[code]["deviation"],
                    by_code[code]["target_pct"],
                    by_code[code]["suggestion"],
                ),
                "暂停",
            )
        for code in ("C", "D"):
            self.assertEqual(by_code[code]["suggestion"], "建议卖出")
            self.assertEqual(
                dca_suggestion(
                    by_code[code]["valuation_signal"],
                    by_code[code]["deviation"],
                    by_code[code]["target_pct"],
                    by_code[code]["suggestion"],
                ),
                "暂停",
            )

        # 合并桶：+6% 非高估 -> 均持有；+6% 高估 -> 冻结成员与活跃成员均建议卖出；+8% 非高估 -> 均建议卖出
        def _bucket(group_val: float, active_sig: str) -> dict:
            funds = [
                {
                    "fund_code": "OLD",
                    "fund_name": "存量限购",
                    "role": "美股科技",
                    "current_value": group_val * 0.5,
                    "target_pct": 0.0,
                    "has_target": True,
                    "valuation_signal": "",
                },
                {
                    "fund_code": "NEW",
                    "fund_name": "增量通道",
                    "role": "美股科技",
                    "current_value": group_val * 0.5,
                    "target_pct": 0.20,
                    "has_target": True,
                    "valuation_signal": active_sig,
                },
            ]
            return {f["fund_code"]: f for f in calculate_rebalancing(funds, 10000.0, allow_core_sell=True)}

        soft_normal = _bucket(2600.0, "正常")
        self.assertEqual(soft_normal["OLD"]["suggestion"], "持有")
        self.assertEqual(soft_normal["NEW"]["suggestion"], "持有")
        self.assertEqual(
            dca_suggestion("正常", soft_normal["NEW"]["deviation"], 0.20, soft_normal["NEW"]["suggestion"]),
            "暂停",
        )

        soft_overvalued = _bucket(2600.0, "高估")
        self.assertEqual(soft_overvalued["OLD"]["suggestion"], "建议卖出")
        self.assertEqual(soft_overvalued["NEW"]["suggestion"], "建议卖出")
        self.assertAlmostEqual(soft_overvalued["OLD"]["rebalance_amount"], 300.0)
        self.assertAlmostEqual(soft_overvalued["NEW"]["rebalance_amount"], 600.0)

        hard_normal = _bucket(2800.0, "低估")
        self.assertEqual(hard_normal["OLD"]["suggestion"], "建议卖出")
        self.assertEqual(hard_normal["NEW"]["suggestion"], "建议卖出")

    @patch("fund_monitor.sync_parent_page_strategy_callout")
    @patch("fund_monitor.requests.patch")
    @patch("fund_monitor.requests.get")
    def test_update_market_callout_preserves_same_day_decision_and_renders_erp(
        self, mock_get: MagicMock, mock_patch: MagicMock, mock_sync: MagicMock
    ) -> None:
        from datetime import datetime, timedelta
        from fund_monitor import CST, update_market_callout

        today = datetime.now(CST).date().strftime("%Y-%m-%d")
        yesterday = (datetime.now(CST).date() - timedelta(days=1)).strftime("%Y-%m-%d")

        same_day_block = (
            "<!-- INTRADAY_DECISION -->\n"
            f"🎯 午盘截单决策 {today}\n"
            "- 示例基金：维持持有\n"
            "<!-- /INTRADAY_DECISION -->"
        )
        prior_day_block = (
            "<!-- INTRADAY_DECISION -->\n"
            f"🎯 午盘截单决策 {yesterday}\n"
            "- 昨日动作：已过期\n"
            "<!-- /INTRADAY_DECISION -->"
        )

        hs300_temp = {
            "signal": "低估",
            "pe": 12.1,
            "pb": 1.25,
            "erp": 5.85,
            "pe_pct": 0.28,
            "pb_pct": 0.22,
            "erp_pct": 0.78,
            "pe_sig": "低估",
            "pb_sig": "低估",
            "erp_sig": "低估",
            "method": "5年分位",
        }
        a500_temp = {
            "signal": "正常",
            "pe": 23.4,
            "pb": 1.9,
            "erp": 2.45,
            "pe_pct": 0.55,
            "pb_pct": 0.42,
            "erp_pct": 0.48,
            "pe_sig": "正常",
            "pb_sig": "正常",
            "erp_sig": "正常",
            "method": "5年分位",
        }

        # 1. 同日决策块必须完整保留在 <!-- MARKET_CALLOUT --> 后且位于 📊 市场温度 之前
        get_resp = MagicMock(status_code=200)
        get_resp.json.return_value = {
            "description": [
                {
                    "plain_text": (
                        "🎯 长期投资配置方案：\n"
                        "<!-- MARKET_CALLOUT -->\n"
                        f"{prior_day_block}\n"
                    )
                }
            ]
        }
        mock_get.return_value = get_resp
        mock_patch.return_value = MagicMock(status_code=200)

        update_market_callout(
            12.1, 1.25, 23.4, 1.9, 2.41,
            bond_signal="高估", a500_signal="正常",
            hs300_temp=hs300_temp, a500_temp=a500_temp,
        )
        desc_expired = mock_patch.call_args.kwargs["json"]["description"][0]["text"]["content"]
        self.assertNotIn("INTRADAY_DECISION", desc_expired)
        self.assertNotIn(yesterday, desc_expired)
        self.assertIn("5.85%", desc_expired)
        self.assertIn("5年78%分位", desc_expired)
        self.assertIn("2.45%", desc_expired)
        self.assertIn("5年48%分位", desc_expired)
        self.assertIn("多项低估", desc_expired)
        self.assertLess(len(desc_expired), 1900)

        # 2. 当日决策块应精确保留
        mock_patch.reset_mock()
        mock_sync.reset_mock()
        get_resp.json.return_value = {
            "description": [
                {
                    "plain_text": (
                        "🎯 长期投资配置方案：\n"
                        "<!-- MARKET_CALLOUT -->\n"
                        f"{same_day_block}\n"
                        "———————————————————————————\n"
                        f"📊 市场温度 {today}：\n旧内容"
                    )
                }
            ]
        }
        update_market_callout(
            12.1, 1.25, 23.4, 1.9, 2.41,
            bond_signal="高估", a500_signal="正常",
            hs300_temp=hs300_temp, a500_temp=a500_temp,
        )
        desc_same = mock_patch.call_args.kwargs["json"]["description"][0]["text"]["content"]
        self.assertNotIn("<!-- INTRADAY_DECISION -->", desc_same)
        self.assertNotIn("<!-- /INTRADAY_DECISION -->", desc_same)
        self.assertIn(f"🎯 午盘截单决策 {today}", desc_same)
        self.assertIn("- 示例基金：维持持有", desc_same)
        idx_marker = desc_same.index("<!-- MARKET_CALLOUT -->")
        idx_decision = desc_same.index(f"🎯 午盘截单决策 {today}")
        idx_temp = desc_same.index(f"📊 市场温度 {today}")
        self.assertTrue(idx_marker < idx_decision < idx_temp)
        self.assertLess(len(desc_same), 1900)
        mock_sync.assert_called_once_with(desc_same)

        # 3. 新版无 HTML 注释标记的当日决策块也应精确保留
        mock_patch.reset_mock()
        mock_sync.reset_mock()
        clean_same_day_block = (
            "———————————————————————————\n"
            f"🎯 午盘截单决策 {today} 14:35：\n"
            "🟢 买｜天弘纳指100D (022525)｜¥100 (限额)"
        )
        get_resp.json.return_value = {
            "description": [
                {
                    "plain_text": (
                        "🎯 长期投资配置方案：\n"
                        "<!-- MARKET_CALLOUT -->\n"
                        f"{clean_same_day_block}\n"
                        "———————————————————————————\n"
                        f"📊 市场温度 {today}：\n旧内容"
                    )
                }
            ]
        }
        update_market_callout(
            12.1, 1.25, 23.4, 1.9, 2.41,
            bond_signal="高估", a500_signal="正常",
            hs300_temp=hs300_temp, a500_temp=a500_temp,
        )
        desc_clean = mock_patch.call_args.kwargs["json"]["description"][0]["text"]["content"]
        self.assertNotIn("INTRADAY_DECISION", desc_clean)
        self.assertIn("天弘纳指100D (022525)｜¥100 (限额)", desc_clean)
        self.assertLess(desc_clean.index("天弘纳指100D"), desc_clean.index(f"📊 市场温度 {today}"))

    def test_extract_history_from_df_date_detection_and_window(self) -> None:
        from datetime import datetime, timedelta
        from fund_monitor import CST, _extract_history_from_df

        today = datetime.now(CST).date()
        old_date = (today - timedelta(days=365 * 6)).strftime("%Y-%m-%d")
        recent_date_1 = (today - timedelta(days=10)).strftime("%Y/%m/%d")
        recent_date_2 = today.strftime("%Y-%m-%d")

        class _FakeDF:
            def __init__(self, columns, rows):
                self.columns = columns
                self._rows = rows
                self.empty = len(rows) == 0

            def iterrows(self):
                for i, r in enumerate(self._rows):
                    yield i, r

        df = _FakeDF(
            ["date", "滚动市盈率"],
            [
                {"date": recent_date_2, "滚动市盈率": "13.5"},
                {"date": old_date, "滚动市盈率": "9.9"},
                {"date": recent_date_1, "滚动市盈率": 12.8},
                {"date": today.strftime("%Y-%m-%d"), "滚动市盈率": "13.6"},  # 同日覆盖
                {"date": (today - timedelta(days=2)).strftime("%Y-%m-%d"), "滚动市盈率": "-"},
            ],
        )
        history = _extract_history_from_df(df, ["滚动市盈率"], years=5, positive_only=True)
        self.assertEqual(len(history), 2)
        self.assertEqual(history[0][1], 12.8)
        self.assertEqual(history[1], (recent_date_2, 13.6))

    def test_dca_suggestion_float_boundary_parity(self) -> None:
        from fund_monitor import dca_suggestion

        # IEEE-754 下 0.45-0.40、0.25-0.20、0.85-0.80 均为 0.04999999999999999
        for dev in (0.45 - 0.40, 0.25 - 0.20, 0.85 - 0.80):
            for val in ("低估", "正常", "高估", "暂无"):
                self.assertEqual(dca_suggestion(val, dev, 0.40, "持有"), "暂停")

        # 负向 -5% 边界同样应精确命中低配档位（如 0.40-0.45 == -0.04999999999999999）
        self.assertEqual(dca_suggestion("低估", 0.40 - 0.45, 0.45, "建议买入"), "200%")
        self.assertEqual(dca_suggestion("正常", 0.40 - 0.45, 0.45, "建议买入"), "150%")

    @patch("fund_monitor.sync_parent_page_strategy_callout")
    @patch("fund_monitor.requests.patch")
    @patch("fund_monitor.requests.get")
    def test_update_market_callout_caps_oversized_intraday_decision(
        self, mock_get: MagicMock, mock_patch: MagicMock, mock_sync: MagicMock
    ) -> None:
        from datetime import datetime
        from fund_monitor import CST, update_market_callout

        today = datetime.now(CST).date().strftime("%Y-%m-%d")
        long_lines = [
            f"- 动作{i}：{'示例基金建议保持关注并核对在途与7天锁定期上限。' * 10}"
            for i in range(1, 8)
        ]
        oversized_block = "\n".join([
            "<!-- INTRADAY_DECISION -->",
            f"🎯 午盘截单决策 {today}",
            *long_lines,
            "<!-- /INTRADAY_DECISION -->",
        ])
        self.assertGreater(len(oversized_block), 1600)

        get_resp = MagicMock(status_code=200)
        get_resp.json.return_value = {
            "description": [
                {
                    "plain_text": (
                        "🎯 长期投资配置方案：\n"
                        "⏳ 目标持有期：30年\n"
                        "📈 预期年化：6-9%，进取目标10%\n"
                        "⚖️ 配置比例：债券20%，股票80%\n"
                        f"🔗 盘中估值看板：{PAGES_URL}\n"
                        "<!-- MARKET_CALLOUT -->\n"
                        f"{oversized_block}\n"
                        f"📊 市场温度 {today}：\n旧内容"
                    )
                }
            ]
        }
        mock_get.return_value = get_resp
        mock_patch.return_value = MagicMock(status_code=200)

        hs300_temp = {
            "signal": "低估",
            "pe": 12.1,
            "pb": 1.25,
            "erp": 5.85,
            "pe_pct": 0.28,
            "pb_pct": 0.22,
            "erp_pct": 0.78,
            "pe_sig": "低估",
            "pb_sig": "低估",
            "erp_sig": "低估",
            "method": "5年分位",
        }
        a500_temp = {
            "signal": "正常",
            "pe": 23.4,
            "pb": 1.9,
            "erp": 2.45,
            "pe_pct": 0.55,
            "pb_pct": 0.42,
            "erp_pct": 0.48,
            "pe_sig": "正常",
            "pb_sig": "正常",
            "erp_sig": "正常",
            "method": "5年分位",
        }
        update_market_callout(
            12.1, 1.25, 23.4, 1.9, 2.41,
            bond_signal="高估", a500_signal="正常",
            hs300_temp=hs300_temp, a500_temp=a500_temp,
        )

        desc = mock_patch.call_args.kwargs["json"]["description"][0]["text"]["content"]
        self.assertLessEqual(len(desc), 1900)
        self.assertNotIn("<!-- INTRADAY_DECISION -->", desc)
        self.assertNotIn("<!-- /INTRADAY_DECISION -->", desc)
        self.assertIn(f"🎯 午盘截单决策 {today}", desc)
        self.assertIn("…(已截断)", desc)
        self.assertIn(f"📊 市场温度 {today}", desc)
        self.assertIn("🇺🇸 纳指温度：250日线/回撤", desc)

        idx_hdr = desc.index(f"🎯 午盘截单决策 {today}")
        idx_trunc = desc.index("…(已截断)")
        idx_temp = desc.index(f"📊 市场温度 {today}")
        self.assertTrue(idx_hdr < idx_trunc < idx_temp)
        mock_sync.assert_called_once_with(desc)


if __name__ == "__main__":
    unittest.main()
