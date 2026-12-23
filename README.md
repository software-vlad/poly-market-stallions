# 🐎 Poly Market Stallions — Polymarket Wallet Scraper + Evaluator + Dashboard

Tools for finding high-performing Polymarket / Future.News BTC 5-minute traders: scrape wallets from market pages, evaluate their PnL stats, and filter "stallions" (7D PnL ≥ $2,000, Profit Factor ≥ 1.09, all-time PnL > $0). Includes a real-time SSE web dashboard on port 6236.

**DISCLAIMER: This is a research/analytics tool for public market data. Do not use for anything illegal. I am not responsible for anything. Not financial advice. You assume all risk.**

---

## What's inside

| File | Role |
|------|------|
| `polymarket_api_wall_scraper.py` | Zero-selenium direct REST scraper for Polymarket Gamma/Data APIs + Future.News. Regex-scans raw JSON for `0x...` wallets, appends to `discovered_wallets.txt`. |
| `selenium_wallet_scraper.py` | Pure Selenium worker — continuously refreshes 5M market pages, intercepts XHR `/fda/api/v1/market?`, extracts unique wallets. |
| `evaluator_dashboard.py` | Evaluates candidate wallets across M=4 parallel workers via REST API, filters stallions, hosts SSE dashboard at `http://localhost:6236`. |
| `test_polymarket_5mcrypto_api.py` | Direct 2-route raw JSON test: undetected-chromedriver, Tab 1 XHR intercept, Tab 2 limit-100 JSON fetch. |
| `OLDfind_polymarket_5m_stallions.py` | Legacy version of the BTC-only 5M stallions dashboard. |

---

## Why it's useful

- **Zero-selenium path** — the REST scraper hits Gamma/Data APIs directly, no browser needed for the fast path.
- **Wallet extraction at scale** — regex over raw JSON response bodies catches wallets that the API doesn't expose as structured fields.
- **Profit-factor filtering** — not just PnL; filters for consistent winners (PF ≥ 1.09) not lucky streaks.
- **SSE dashboard** — live stream of evaluation results, no polling.
- **Parallel workers** — M=4 concurrent evaluation workers to keep up with 5-minute candle closes.

---

## Quick start

```bash
pip install selenium undetected-chromedriver

# Scrape wallets (fast path, no browser)
python3 polymarket_api_wall_scraper.py

# Or browser path
python3 selenium_wallet_scraper.py

# Evaluate + dashboard
python3 evaluator_dashboard.py
# Open http://localhost:6236
```

---

## Notes

- API auth tokens and Cloudflare cookies are read from env/args, not hardcoded (see `.gitignore` for runtime artifacts).
- `discovered_wallets.txt` and evaluation JSONs are runtime artifacts — keep local.

---

## Keywords

polymarket, future.news, wallet scraper, trader analytics, PnL, profit factor, BTC 5m, 5-minute market, detection, stallion, evaluator, dashboard, SSE, selenium, chromedriver, REST API, gamma-api, data-api, wallet extraction, 0x address, trading bot, crypto, prediction markets, research, automation, Python, quick start