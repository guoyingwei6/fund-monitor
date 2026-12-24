# 基金组合监控 · Fund Monitor

> 个人基金全流程管理套件：午盘实时估值与 Bark 异动预警（Cloudflare Worker 原生 Cron 准点调度）、三层高准度行情管道、GitHub Pages 在线看板（支持 Notion 原生 Embed 预览）、盘后净值自动归档与再平衡建议，以及多 Agent 协同的截图流水记账。

---

## 预览

### 1. Notion 基金投资管理主页
> 作为唯一事实来源（SSOT），沉淀长期复利核心资产、`20:80` 股债五桶配置、再平衡调仓建议与四大市场估值温度。支持通过原生 `/embed` 区块内嵌盘中实时看板。

![Notion 基金组合监控主页](docs/preview.png)

### 2. 在线盘中估值看板
> GitHub Pages 纯前端看板，多端响应式适配，交易时间内全天实时展示三层估值并支持本地自选观察。
>
> 🔗 在线访问地址：[https://guoyingwei6.github.io/fund-monitor/](https://guoyingwei6.github.io/fund-monitor/)

---

## 项目介绍

个人基金组合的全流程自动化管理套件。系统由以下**三大核心模块**协同运作，兼顾“午盘战术异动响应”与“长期稳健复利管理”：

1. **午盘异动监控与三层估值看板**：
   - **Cloudflare 原生 Cron 准点巡检**：工作日午盘 **`13:05–14:50`（北京时间）** 由 Cloudflare Worker（`fund-image`）原生 Cron Trigger（`5,20,35,50 5-6 * * MON-FRI`）每 15 分钟触发 GitHub Actions `intraday_alert.yml`，另设 GitHub Actions `14:27 CST`（`27 6 * * 1-5`）兜底与 `15:06–16:30` 收盘复盘缓冲窗口。
   - **早盘静音机制**：早盘（`09:25–11:35`）默认静音不推 Bark（场外基金统一按 `15:00` 收盘净值成交，午盘信号更准）；网页看板仍全天实时展示估值。
   - **三层高准度估值管道**：
     1. ETF 联接基金优先采用腾讯免 Referer **场内目标 ETF 实时现价 × 95%**（`TARGET_ETF_MAP`）；
     2. 美股纳指 100 QDII 采用 **隔夜 `.NDX` 收盘实涨跌 × 95%**（阈值 `±2.0%`，同指数去重仅推一次；精准区分 A 股标普红利与美股 QDII）；
     3. 主动混合基采用新浪 `fu_{code}` 盘中估值（前端经 `https://fund.guoyingwei.top/quotes` 只读 CORS 代理拉取）；纯债基金明示「盘中无估算 · 待收盘净值」。
   - **自动降噪**：自动跳过已清仓且 `目标占比 = 0%` 的历史旧基。
2. **盘后每日归档与再平衡建议**：
   - **收盘净值自动同步**：每个工作日收盘后（`19:00 CST`）自动抓取天天基金官方确认净值（T+1），沉淀至 Notion 数据库并导出公开看板静态文件。
   - **合并桶调仓与四大市场温度**：结合沪深 300 PE/PB、中证 A500（参考中证 500 PE/PB）、中国 10 年国债收益率分位、恒生股息率与 250 日线、纳斯达克 100 趋势/回撤，以及同 `功能定位` 合并桶再平衡与定投倍率矩阵输出量化建议。
3. **多 Agent 截图流水记账与协同**：
   - **唯一事实来源（SSOT）**：以 Notion「投资理财」（`基金持仓` + `交易流水` +《投资规划章程与多 Agent 协同协议》）作为唯一主库，三端（Grok Bot / Muse / Antigravity）对等读写。
   - **直接发图核验入库**：日常直接将支付宝持仓或交易截图发给任一 Agent，视觉提取并与官方净值交叉校验后幂等写入 Notion（旧版手机快捷指令正则 OCR 因易把千分位/小数点识别错位已停用；仓库仍保留 `record_trade.yml` 与 `record_trade_image.yml` 自动化入库工作流）。

关于唯一事实来源、动态调整授权规则与公开接口协同规范，见 Notion「投资理财」子页《投资规划章程与多 Agent 协同协议》。

---

## 核心架构：双轨数据同步与混合调度机制

为满足“长期稳健资产严密监控”与“短期自选观察灵活轻量”的不同需求，本项目采用**双轨分离同步 + Cloudflare/GitHub 混合调度架构**：

```
┌────────────────────────────────────────────────────────┐
│  Notion 数据库（唯一事实来源 SSOT）                       │
│  • 基金持仓 / 交易流水 / 投资规划章程与多 Agent 协同协议    │
│  • 公开仓库严禁存储个人持仓金额、份额明细与订单隐私         │
└───────────┬────────────────────────────────┬───────────┘
            │ 1. 午盘巡检读取                 │ 2. 每日 19:00 同步导出
            ▼                                ▼
┌───────────────────────────┐    ┌───────────────────────────┐
│ Cloudflare Worker          │    │ 静态数据 funds.json       │
│ (fund.guoyingwei.top)     │    │ • 仅含公开代码/名称/阈值    │
│ • 原生 Cron (13:05-14:50)  │    │ • 自动剔除 0 份额旧基     │
│   → 触发 intraday_alert   │    │ • 随 GitHub Pages 部署    │
│ • GET /quotes (CORS 代理)  │    └─────────────┬─────────────┘
│   → 新浪 fu_ 盘中估值      │                  │
└───────────┬───────────────┘                  │
            │ 3. GitHub Actions 调三层行情      │
            │    超阈值 Bark 推送（早盘静音）    │ 4. 打开时拉取合并
            ▼                                  ▼
┌────────────────────────────────────────────────────────┐
│  GitHub Pages 实时看板（含 Notion 内嵌 /embed 预览）      │
│  • [Notion主仓]：自动同步自 funds.json（不复活已删旧基）   │
│  • [自选观察]：网页端随手添加，仅存浏览器 localStorage     │
│  • quotes.json 仅作当日兜底，非今日日期自动忽略            │
└────────────────────────────────────────────────────────┘
```

### 1. Notion 核心主仓：自动同步与午盘云端哨兵
- **数据归属**：Notion `基金持仓` / `交易流水` 数据库是唯一的真实数据源。
- **午盘准点巡检**：工作日 `13:05–14:50`（UTC+8），Cloudflare Worker 原生 Cron 触发 `intraday_alert.yml` 运行 `fund_intraday_alert.py`（另保留 `14:27 CST` GitHub Actions 兜底），实时读取 Notion 持仓与三层行情，超阈值时通过 Bark 推送通知并携带看板直达链接。
- **看板自动更新**：每日收盘更新或手动触发同步时，脚本将活跃持仓导出为轻量公开的 `fund-alert-pages/data/funds.json`（自动剔除 `持有份额 = 0` 且 `目标占比 = 0%` 的已清仓旧基）。网页端每次载入自动合并，并在 `data/quotes.json` 非今日日期时自动忽略过期缓存。

### 2. 网页端自选观察：本地沙箱隔离
- **轻量观察**：在网页端点击「+ 添加自选基金」，输入 6 位代码即可实时查看估值与走势。
- **零污染**：自选基金标记为 `[自选观察]`，数据**仅存储在当前浏览器的 `localStorage` 中**，绝不反向写回 Notion，不污染长期复利核心资产库。

---

## 投资策略说明

本项目基于 **`债券 20% : 股票 80%` 五桶核心架构（`20 / 30 / 20 / 15 / 15`）** 与 **固定比例增量再平衡** 策略：

| 资产层 | 功能定位 | 目标占比 | 定位说明 |
|--------|----------|----------|----------|
| 债券层 | `稳定收益` | `20%` | 纯债底仓与再平衡弹药 |
| 股票层 | `美股科技` | `30%` | 纳斯达克 100 核心宽基指数 |
| 股票层 | `中国成长` | `20%` | 中证 A500 核心宽基指数 |
| 股票层 | `A股红利` | `15%` | A 股红利低波指数（多行业防守） |
| 股票层 | `港股红利` | `15%` | 港股通红利低波指数（离岸红利） |
| 股票层 | `卫星清退` | `0%` | 历史旧基只出不进，清零后自动隐藏 |

**核心原则：**

1. **一桶一基 · 禁开基金超市** — 终态严格控制为核心五桶「一桶一基」，日常三端 Agent 不擅自推荐或新增第 6 个主线代码；未来若随市场变化需调整，须遵循「本人明确提出 → 对照前期基调与规范把关 → 二次确认」流程，且优先「一进一出」。
2. **同「功能定位」合并桶再平衡** — 当同一 `功能定位`（如 `美股科技`）下并存存量冻结旧基（`目标占比 = 0%`）与唯一增量通道（填满该桶目标占比）且合计目标 `> 0%` 时，[fund_monitor.py](fund_monitor.py) 按合计市值统一考核 `±5%` 偏离，不为 `0%` 冻结行提示买入；`卫星清退` 且 `持有份额 = 0` 的旧基会在 Notion「总览」视图、盘中监控与看板导出中自动隐藏。
3. **增量再平衡与定投调节** — 偏离超过 **5%**（`REBALANCE_THRESHOLD = 0.05`）时标记「建议买入」或「建议卖出」，小资金优先采用「超配暂停新增定投 + 新增资金投向低配/低估标的」，减少无谓赎回费。

---

## 主要特点

- **午盘准点预警** — Cloudflare Worker 原生 Cron Trigger 每 15 分钟准点触发 `intraday_alert.yml`（早盘静音不扰民，`14:27 CST` 兜底），涨跌超阈值推送 Bark 并直达看板
- **三层高准度估值** — 腾讯场内目标 ETF 实时现价 `× 95%` + 隔夜 `.NDX` 收盘实涨跌 `× 95%`（同指数去重）+ 新浪 `fu_` 代理估值，纯债明示无盘中估算
- **在线估值看板** — GitHub Pages 轻量响应式静态站，通过 `https://fund.guoyingwei.top/quotes` 规避浏览器 Referer 拦截，支持 Notion 原生 `/embed` 内嵌预览
- **自动更新净值** — 每个工作日 `19:00 CST` 自动拉取天天基金确认净值（T+1）并导出公开 `funds.json`
- **合并桶再平衡** — 支持同 `功能定位` 多基金合并考核 `±5%` 偏离、`0%` 目标旧基只出不进自动隐身
- **四大市场温度** — 每日抓取沪深 300 PE/PB、中证 500 参考 PE/PB、中国 10 年国债收益率分位、恒生股息率/250日线及纳斯达克 100 趋势/回撤
- **多 Agent 截图记账** — 支持 `Grok Bot / Muse / Antigravity` 视觉提取入库，保留 `record_trade.yml` 与 `record_trade_image.yml` 自动化校验工作流，`OCR原文` 自动脱敏银行卡尾号
- **公开选基 CLI** — 内置 `fund_lookup.py`（东财主源 + 腾讯免 Referer 自动回退），无 Key 查净值、费率、规模与实时限额
- **完备测试覆盖** — 全套 **43 项** 单元测试覆盖午盘静音判定、目标 ETF/NDX 映射与去重、合并桶再平衡、OCR 脱敏解析与防重复入库

---

## 技术栈

| 层次 | 技术 |
|------|------|
| 盘后净值与基金详情 | 天天基金（东方财富）公开 API |
| 盘中三层估值管道 | 腾讯行情 `qt.gtimg.cn`（目标 ETF / `.NDX`）+ 新浪财经 `fu_{code}` |
| CORS 代理与定时触发 | Cloudflare Worker (`fund-image` · `https://fund.guoyingwei.top`) 原生 Cron Trigger |
| 指数宏观温度 | `akshare`（沪深 300 / 中证 500 / 10年国债 / 恒生 / 纳指 100） |
| 移动端推送 | Bark（POST JSON + 自动 GET 降级回退） |
| 实时看板前端 | GitHub Pages（HTML5 / CSS3 / Vanilla JS） |
| 数据存储与协同 | Notion Database API & Block API |
| 自动化流水线 | GitHub Actions（`intraday_alert.yml` / `daily_update.yml` / `record_trade*.yml`） |
| 运行环境 | Python 3.11 + Node.js/Wrangler（Worker 部署） |

---

## Notion 数据库字段说明

### 基金持仓

| 字段 | 类型 | 说明 |
|------|------|------|
| 基金名称 | 标题 | 基金完整名称（严分 A/C/D 类） |
| 基金代码 | 文本 | 6 位天天基金代码 |
| 功能定位 | 文本 | 合并桶与角色标识：`稳定收益` / `美股科技` / `中国成长` / `A股红利` / `港股红利` / `卫星清退` |
| 资产层 | 选择 | `现金层` / `债券层` / `股票层` |
| 持有份额 | 数字 | 确认后或持仓快照绝对覆盖更新（`待确认` 交易不改此列） |
| 月定投 | 数字 | 基准月定投金额 |
| 周定投 | 公式 | 根据月定投自动换算 |
| 当前净值 | 数字 | 盘后自动更新 |
| 今日涨跌幅 | 百分比 | 盘后自动更新 |
| 今日盈亏 | 公式 | 自动计算（现有资产 × 今日涨跌幅） |
| 现有资产 | 公式 | 自动计算（持有份额 × 当前净值） |
| 配置比例 | 百分比 | 自动更新（当前市值 / 总市值） |
| 目标占比 | 文本 | 手动设定，如 `20%`、`30%`、`0%`（冻结/清退） |
| 目标差值 | 元 | 自动更新（正值=超配，负值=低配） |
| 操作建议 | 选择 | 自动更新：`持有` / `建议买入` / `建议卖出` / `待确认` |
| 估值信号 | 选择 | 自动更新：`低估` / `正常` / `高估` / `暂无` |
| 定投建议 | 选择 | 自动更新：`暂停` / `50%` / `100%` / `150%` / `200%` |
| 更新时间 | 文本 | 自动更新 |

> 推荐给「总览」视图配置过滤条件 `持有份额 > 0 OR 目标占比 != "0%"`：已清零的历史旧基自动隐藏，同时完整保留历史 `交易流水` 关联。

### 交易流水

交易流水用于记录买入、卖出、分红、份额调整和持仓快照，是审计与后续计算真实年化收益率（XIRR）的现金流记录。

| 字段 | 类型 | 说明 |
|------|------|------|
| 交易名称 | 标题 | 自动生成，如 `2026-12-24 某某指数A 买入` |
| 日期 | 日期 | 买入 / 卖出 / 截图记录日期 |
| 买入时间 | 日期 | 买入申请日期 |
| 确认日期 | 日期 | 基金确认日期（`待确认` 留空） |
| 基金 | 关联 | 关联到「基金持仓」对应行 |
| 类型 | 选择 | `买入` / `卖出` / `分红` / `份额调整` / `持仓快照` |
| 状态 | 选择 | `待确认` / `已确认` / `已同步` / `需复核` |
| 金额 | 数字 | 买入为负数，卖出 / 分红为正数，持仓快照为 `0` |
| 待确认金额 | 数字 | 申购/赎回在途金额（`待确认` 交易填正数） |
| 份额变动 | 数字 | 买入确认份额为正，卖出份额为负 |
| 持有份额快照 | 数字 | 资产详情截图中的当前持有份额 |
| 确认净值 | 数字 | 交易确认净值或截图单位净值 |
| 确认金额 | 数字 | 交易确认金额 |
| 手续费 | 数字 | 交易手续费 |
| 订单号 | 文本 | 支付宝交易订单号（优先去重） |
| 来源 | 选择 | `支付宝截图` / `手动录入` / `脚本导入` |
| 去重键 | 文本 | 幂等去重键 |
| 备注 | 文本 | 补充说明 |
| OCR原文 | 文本 | 脱敏后的原始文本或结构化 JSON（自动移除银行卡尾号） |

---

## 使用方法

### 1. 准备 Notion

1. 在 [notion.so/my-integrations](https://www.notion.so/my-integrations) 创建内部集成并复制 Token（`ntn_xxx` 或 `secret_xxx`）
2. 打开 Notion 数据库页面，右上角 `...` → `连接` → 选择该集成
3. 填写每只基金的 `功能定位`、`持有份额` 与 `目标占比`

### 2. 本地运行与测试

```bash
git clone https://github.com/guoyingwei6/fund-monitor.git
cd fund-monitor
pip install -r requirements.txt

# 跑盘后更新
export NOTION_TOKEN=你的token
python fund_monitor.py

# 运行全套单元测试（43 项）
python -m unittest discover -s tests -v
```

### 3. GitHub Actions 自动运行

1. 在仓库 **Settings → Secrets and variables → Actions** 中配置：
   - `NOTION_TOKEN`：Notion 集成 Token
   - `BARK_URL`：Bark 推送地址（形如 `https://bark.example.com/your_key/`）
2. 两条核心调度流水线：
   - **午盘异动监控**（`intraday_alert.yml`）：主触发为 Cloudflare Worker 原生 Cron（工作日 `13:05–14:50 CST` 每 15 分钟一次，早盘静音），另配 GitHub Actions `14:27 CST` 定时兜底。
   - **盘后净值更新**（`daily_update.yml`）：工作日 `19:00 CST` 拉取收盘确认净值、计算合并桶再平衡与四大市场温度，自动同步 `fund-alert-pages/data/funds.json` 并触发 Pages 重新部署。

### 4. 可选环境变量配置

```bash
# 再平衡偏离阈值，默认 0.05（即 ±5%）
export REBALANCE_THRESHOLD=0.05

# 盘中异动提醒阈值（百分比）
export STOCK_ALERT_THRESHOLD=1.5   # 股票层默认 ±1.5%
export BOND_ALERT_THRESHOLD=0.5    # 债券层默认 ±0.5%
export QDII_ALERT_THRESHOLD=2.0    # 美股 QDII 默认 ±2.0%

# 调试开关（日常保持 false）
export FORCE_CHECK=false           # true 时忽略休市/早盘静音判定
export TEST_NOTIFICATION=false     # true 时仅发送一条测试 Bark 通知

# 盘中看板部署地址（Bark 点击直达 & Notion Embed）
export PAGES_URL=https://guoyingwei6.github.io/fund-monitor/
```

定投倍率矩阵（只调节当期新增定投金额，不改长期目标占比；若 `目标占比 = 0%`，定投建议一律为 `暂停`）：

| 估值信号 \ 操作状态 | 建议卖出 | 低配（偏离 ≤ -5%） | 均衡（-5% < 偏离 < +5%） | 超配（偏离 ≥ +5%，未达卖出） |
|--------------------|----------|--------------------|--------------------------|------------------------------|
| 低估 | 暂停 | `200%` | `150%` | `100%` |
| 正常 / 暂无 | 暂停 | `150%` | `100%` | `50%` |
| 高估 | 暂停 | `50%` | `50%` | 暂停 |

### 5. 记录支付宝交易与持仓快照

- **日常推荐（多 Agent 视觉入库）**：直接把支付宝「资产详情」或「交易详情」截图发给 `Grok Bot / Muse / Antigravity` 任一端，由 Agent 核对 `持有份额 × 单位净值 ≈ 持有金额`（或交易金额恒等式）后幂等写入 Notion。**`待确认` 交易绝不修改 `持有份额`**。
- **脚本 / 工作流入口**：仓库提供 `record_trade_from_ocr.py` 与 `.github/workflows/record_trade.yml`，支持订单号优先去重、`待确认 → 已确认` 状态升级、银行卡尾号自动脱敏及 `--no-update-holdings` 历史补录。

```bash
export NOTION_TOKEN=你的token
export NOTION_DATABASE_ID=基金持仓数据库ID
export NOTION_TRADES_DATABASE_ID=交易流水数据库ID

python record_trade_from_ocr.py --ocr-file ocr.txt --dry-run
python record_trade_from_ocr.py --ocr-file ocr.txt
python record_trade_from_ocr.py --ocr-file ocr.txt --no-update-holdings
```

### 6. Cloudflare Worker（`fund-image` · `https://fund.guoyingwei.top`）

代码位于 `cloudflare/fund-image/`（`wrangler.jsonc` 与 `src/index.js`），对外绑定自定义域名 **`https://fund.guoyingwei.top`**（内部脚本名保留 `fund-image` 以复用既有加密 Secrets），同时承担三项职责：

1. **`scheduled` 原生 Cron Trigger**：`5,20,35,50 5-6 * * MON-FRI`（对应北京时间工作日午盘 `13:05–14:50` 每 15 分钟一次），调用 GitHub API 分发 `intraday_alert.yml`。
   > 注意：Cloudflare Cron（Quartz 语法）中数字 `1-5` 代表周日到周四，工作日务必写作 **`MON-FRI`**。
2. **`GET /quotes?codes=018463,002079,260108`**：只读公开的新浪 `fu_`（GB18030 解码）盘中估值 CORS 代理（15s 边缘缓存），供 GitHub Pages 看板规避浏览器 Referer 拦截。
3. **`POST /recognize` & `POST /import`**：历史原图 AI 字段提取入口（默认模型 `@cf/qwen/qwen3.8-27b` + `record_trade_from_image.py` / `record_trade_image.yml` 严格数学恒等式校验）。日常记账已改为直接发截图给多端 Agent（旧手机快捷指令方案已停用），代码保留备查。

部署参考：

```bash
cd cloudflare/fund-image
npx wrangler@4 secret put GITHUB_TOKEN   # 仅授权本仓库 Actions 写权限的 fine-grained token
npx wrangler@4 secret put UPLOAD_TOKEN   # 仅 /recognize 和 /import 需要
npx wrangler@4 deploy
```

本地只读校验原图提取 JSON（`record_trade_from_image.py`）：

```bash
python record_trade_from_image.py --json-file preview-trade.json --validate-only
python record_trade_from_image.py --json-file preview-trade.json --dry-run
```

---

## 数据来源说明

| 数据 | 来源 | 说明 |
|------|------|------|
| 盘后确认净值 | 天天基金（东方财富）API | 每日收盘后约 18:00 更新，T+1 确认净值 |
| 联接基目标 ETF 实时价 | 腾讯行情 `qt.gtimg.cn` | 免 Referer，按 `实时现价 × 95%` 估算 |
| 美股纳指 100 涨跌 | 腾讯行情 `s_usNDX` | 隔夜 `.NDX` 收盘实涨跌 `× 95%`（同指数去重） |
| 主动混合基盘中估算 | 新浪财经 `fu_{code}` | 服务端带 Referer，前端经 `https://fund.guoyingwei.top/quotes` 代理 |
| 沪深 300 / 中证 500 PE/PB | `akshare` / 乌龟量化 | 中证 A500 暂以中证 500 作参考 |
| 港股温度 | `akshare` / 乐咕恒生股息率 + 新浪恒生日线 | 股息率 + 250 日线综合评分 |
| 纳指温度 | `akshare` / 新浪纳斯达克 100 日线 | 250 日线与近一年回撤 |
| 债券温度 | `akshare` / 中国 10 年国债收益率 | 近 5 年收益率分位 |

> 所有数据均来自公开免费接口，无需注册或付费。

### 公开行情与选基查询 CLI（`fund_lookup.py`）

无需 API Key，供本地复盘或 Agent 直接查询净值、估值、费率、规模与实时申购限额：

```bash
# 批量查询基金详情与最新净值（自动回退腾讯免 Referer 行情）
python fund_lookup.py 016452 022525 008163
python fund_lookup.py 016452 022525 --json

# 按关键词搜索公募基金
python fund_lookup.py --search 纳斯达克100 --limit 10
```

| 用途 | 公开接口 | 备注 |
|------|----------|------|
| 极简净值/涨跌 | `https://qt.gtimg.cn/q=jj{code}` | 免 Key、免 Referer，受限沙箱首选 |
| 场内目标 ETF / 美股指数 | `https://qt.gtimg.cn/q=sz159361,sh515450,sz159545,s_usNDX` | 免 Referer 毫秒级真实成交价 |
| 场外盘中估值（直连） | `https://hq.sinajs.cn/list=fu_{code}` | 需带 `Referer: https://finance.sina.com.cn` |
| 场外盘中估值（浏览器代理） | `https://fund.guoyingwei.top/quotes?codes=018463,002079` | 只读 CORS 代理（15s 缓存） |
| 批量净值+盘中估值 | `https://fundmobapi.eastmoney.com/FundMNewApi/FundMNFInfo` | JSON，含 `NAV`/`PDATE`/`GSZZL` |
| 费率/规模/基准 | `https://fundmobapi.eastmoney.com/FundMNewApi/FundMNDetailInformation` | JSON，含管理费、托管费、销售服务费 |
| 实时限购状态 | `https://fund.eastmoney.com/{code}.html` + `api.fund.eastmoney.com/f10/jjgg?type=5` | 实时限额文案与最新申赎公告 |
| 搜基代码 | `https://fundsuggest.eastmoney.com/FundSearch/api/FundSearchAPI.ashx?m=1&key=...` | 仅筛选 `CATEGORY=700` 基金 |

---

## 版本更新日志

### v2.3.0 · 2026-12-24
- 架构：午盘定时巡检迁至 Cloudflare Worker（`fund-image`）原生 Cron Trigger（`5,20,35,50 5-6 * * MON-FRI`，北京时间工作日 `13:05–14:50` 每 15 分钟一次，另留 `14:27 CST` GitHub Actions 兜底），绑定自定义域名 `https://fund.guoyingwei.top` 提供 `/quotes` 新浪估值只读 CORS 代理
- 策略：确立 Notion「投资理财」与本仓库为多 Agent（Grok Bot / Muse / Antigravity）唯一事实来源，升级 `20% 债 : 80% 股` 五桶架构（`20/30/20/15/15`）与「一桶一基 · 禁开基金超市」治理规则（动态调整须本人明确提出并二次确认），支持同 `功能定位` 多基金合并桶再平衡与已清仓 `0%` 旧基自动隐藏
- 行情：升级三层高准度盘中估值管道（腾讯场内目标 ETF 实时现价 `× 95%` + 隔夜 `.NDX` 收盘实涨跌 `× 95%` 同指数去重 + 主动基新浪 `fu_` 代理），修正 A 股标普红利基金被误判为美股 QDII 的问题，早盘默认静音仅午盘推送 Bark
- 修复：修复 `akshare` 估值温度接口兼容、看板 `v_jj` 净值字段索引错位、`quotes.json` 跨日过期缓存覆盖与本地已删基金复活问题；补齐 `fund_lookup.py` 公开选基 CLI、`record_trade_from_ocr.py` 银行卡尾号脱敏及全套 43 项单元测试

### v2.2.0 · 2026-10-21
- 新增：Cloudflare Workers AI 原图结构化字段提取与严格数学恒等式入库校验（`cloudflare/fund-image/`、`record_trade_from_image.py`、`record_trade_image.yml`、`image_trade.schema.json`）


### v2.1.4 · 2026-09-14
- 优化：看板前端升级为多源估值容灾管道（云端巡检快照 `data/quotes.json` + 天天基金官方公开 JSONP `fundgz` + 腾讯证券开放行情 `qt.gtimg` + 东财移动端 + 新浪财经）
- 优化：云端 GitHub Actions 巡检自动输出实时估值快照，彻底消弭浏览器跨域与新浪防盗链拦截导致前端页面偶发降级显示收盘净值的问题
- 优化：华夏纯债等纯债标的保持「盘中无估算 · 待收盘净值」的专业品种口径，权益与 QDII 标的秒级呈现盘中动态涨跌幅

### v2.1.3 · 2026-09-14
- 修复：精准矫正新浪财经基金实时估值接口（`fu_{code}`）字段索引映射（实时估算净值 `parts[2]`、昨收净值 `parts[3]`、盘中涨跌幅 `parts[6]`、估值时间 `parts[7] + parts[1]`）
- 修复：彻底解决云端 GitHub Actions 异动检测因估值时间字段错位导致误判休市退出的缺陷
- 修复：看板前端双源合并时同步补全昨收净值与估值时间戳，确保实时呈现今日盘中涨跌与时效

### v2.1.2 · 2026-09-14
- 修复：修复前端日期时区换算偏差导致周一盘中误判为周末休市的重大缺陷
- 修复：接入新浪财经实时基金估值（`fu_{code}`）作为双源互补，彻底解决天天基金移动端部分场外与联接基金盘中 `GSZZL` 返回空值问题
- 优化：纯债等无盘中估算标的在交易时段明示「盘中无估算 · 待收盘净值」，杜绝误导显示为「休市中」
- 测试：补全周一早盘时段判定、新浪接口解析与双源估值回退单测，全量 24 项测试通过

### v2.1.1 · 2026-09-12
- 优化：全面移除前端网页端 Bark 地址输入与测试推送按钮，消弭密钥暴露与覆盖云端配置顾虑
- 优化：前端设置弹窗升级为纯净的「看板设置」，明示 GitHub Actions 云端免开机巡检与加密托管状态
- 安全：网页载入时自动清空历史本地存储中残留的 Bark 密钥（localStorage 自动脱敏），保障隐私绝对安全

### v2.1.0 · 2026-09-12
- 新增：Notion 主仓与网页看板双轨自动同步（`funds.json` 自动导出与前端智能合并），Notion 增删基金网页端全自动同步
- 新增：看板基金来源标签体系，明确区分 `[Notion主仓]`（云端自动巡检）与 `[自选观察]`（本地隔离不污染 Notion）
- 优化：重构前端状态胶囊，移除误导性的“未监控”文本与“开始监控”按钮，直接呈现真实的云端监控与休市状态
- 优化：休市与周末自适应回退展示上一交易日收盘确认净值与涨幅（打标 `昨收`），消除刚载入时全屏空白破折号
- 优化：Notion 嵌入式 iframe 容器自适应美化（隐藏多余内边距与留白，专注数据紧凑展示）
- 优化：每日更新工作流与 Pages 部署工作流联动，Notion 资产变动自动触发 Pages 重新构建

### v2.0.0 · 2026-09-12
- 新增：GitHub Actions 盘中异动监控与 Bark 实时推送链路 (`fund_intraday_alert.py` + `intraday_alert.yml`)，每 15 分钟自动巡检持仓涨跌
- 新增：GitHub Pages 独立响应式盘中估值看板 (`fund-alert-pages/`)，支持多终端查阅与实时估值刷新
- 新增：Notion 原生 Embed 区块内嵌实时看板支持，同步脚本自动挂载 Embed 区块，实现 Notion 内直接交互预览
- 优化：Bark 升级为 POST JSON 传输与自动 GET 回退，通知携带跳转链接，轻点直接拉起实时看板
- 优化：盘中脚本剥离重型 `akshare` 依赖，GitHub Actions 依赖安装压缩至 1 秒级，节省 Runner 资源
- 优化：增加 QDII 标的白天股指期货估算特别提示，防范海外时差误判
- 优化：Notion 描述区引入结构化标桩（`<!-- MARKET_CALLOUT -->`），杜绝重复堆叠历史说明
- 优化：天天基金空增长率防御性解析（`safe_float`），防止因除息分红等特殊净值抛异常漏更
- 测试：补全全套单元测试套件（20 项测试覆盖交易状态机、Bark 回退、再平衡公式、Notion Embed 幂等创建）

### v1.5.0 · 2026-06-15
- 新增：Notion「交易流水」数据库支持，用于记录买入 / 卖出 / 分红 / 持仓快照
- 新增：`record_trade_from_ocr.py`，支持解析支付宝基金截图 OCR 文本并写入 Notion
- 新增：GitHub Actions `record_trade.yml`，可由手机快捷指令触发截图导入
- 新增：订单号与去重键机制，避免重复导入同一笔交易
- 新增：`--no-update-holdings`，导入历史截图时可跳过当前持仓份额更新
- 优化：同订单号的 `待确认` 交易在确认后再次导入时会更新原记录并更新持仓份额
- 新增：`估值信号` 与 `定投建议` 字段，用估值和配置偏离调节每周新增定投比例
- 新增：港股、纳指、债券估值信号源，减少 `暂无`；港股用恒生股息率和 250 日线，纳指用 250 日线和回撤，债券用 10 年国债收益率分位
- 修复：Notion 描述区策略说明为空时，自动恢复长期配置说明后再写入市场温度
- 优化：同步将长期配置说明和市场温度写入父页面正文，方便在投资理财总页直接查看

### v1.4.0 · 2026-04-20
- 优化：市场温度显示格式，PE/PB 各自独立一行，两个指数并排显示
- 新增：中证500 PB 数据
- 修复：描述区旧格式行重复累积问题，全面清理历史遗留行

### v1.3.0 · 2026-04-20
- 新增：沪深300 PB（市净率）指标，PE+PB 双维度估值
- 新增：10年期国债收益率 + 股债利差，判断股票相对债券的性价比
- 新增：综合买卖建议，三项指标加权评分后给出操作方向
- 参考范围：PE<12🟢 12-18🟡 >18🔴 ｜ PB<1.2🟢 1.2-1.8🟡 >1.8🔴 ｜ 利差>5%🟢 2-5%🟡 <2%🔴

### v1.2.0 · 2026-04-19
- 新增：沪深 300 / 中证 A500 市场估值温度，写入 Notion 描述区
- 新增：PE 信号分级（🟢 低估 / 🟡 正常 / 🔴 高估）

### v1.1.0 · 2026-04-19
- 新增：配置比例由脚本直接计算写入，移除对第二个数据库的依赖
- 优化：无代码基金正确写入再平衡字段
- 删除：冗余的「调仓金额」字段（与「目标差值」重复）
- 删除：「资产汇总」数据库（合并逻辑到脚本）

### v1.0.0 · 2026-04-19
- 初始版本：天天基金净值自动更新到 Notion
- 支持：持有份额 × 净值 = 现有资产，自动计算
- 支持：再平衡建议（买入 / 卖出 / 持有）
- 支持：GitHub Actions 每工作日定时运行
