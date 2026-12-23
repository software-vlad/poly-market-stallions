# # #!/usr/bin/env python3
# # """
# # FUTURE.NEWS BTC 5M QUANT STALLIONS EVALUATOR & DASHBOARD (PORT 6236)
# # =====================================================================
# #  - ZERO SELENIUM DEPENDENCIES. Runs entirely via lightweight REST API calls.
# #  - Monitors 'discovered_wallets.txt' for new candidate wallet addresses.
# #  - Evaluates candidates across M=4 Parallel Workers using REST API & Hardcoded Cookies.
# #  - Filters qualified "Stallions" (7D PnL >= $2,000, Profit Factor >= 1.09, All-Time PnL > $0).
# #  - Hosts real-time SSE Web Dashboard on http://localhost:6236.
# # """

# # import asyncio
# # import json
# # import os
# # import sys
# # import time
# # import socket
# # import urllib.request
# # import urllib.error
# # import urllib.parse
# # import traceback
# # import webbrowser
# # import threading
# # from datetime import datetime, timezone, timedelta
# # from http.server import HTTPServer, BaseHTTPRequestHandler
# # from socketserver import ThreadingMixIn
# # from collections import deque
# # from typing import Dict, List, Set, Any, Optional, Tuple

# # # ===========================================================================
# # # 1. AUTHENTICATION, HEADERS & BASE PARAMETERS
# # # ===========================================================================
# # AUTHORIZATION_BEARER = (
# #     "Bearer YOUR_FUTURE_NEWS_TOKEN_HERE"
# #     "eyJhdWQiOiJmdXR1cmUubmV3cy9hY2Nlc3MiLCJkYXRhIjp7InVzZXJfaWQiOiIyN2YzYjM3MC1hODk4LTRjNGUtYmFmOS01MWUyYmZkZDY0OTciLCJjbGllbnRfaWQiOiJmdXR1cmUfd2ViXzIwMjYwOTAyLTE0NzUtNmIwMTliZCIsImRldmljZV9pZCI6ImJjNDRiYWYzLTYwOGEtNGYzOS08NzdjLTFiYWY0YWQ5UTQxOSIsImZhdGhlcl9pZCI6IjVkMzc0ZGU3LTM2OGMtNGFkNC1iYzQxLWE0YzQ1NWE0YTg4OSIsImZpbmdlcnByaW50IjoidjE2YTg5YzRmMTJlMGU0NDRlZmY0MTFmNGFlNmI0ZWY2NyIsImFwcCI6ImZ1dHVyZSIsInBsYXRmb3JtIjoid2ViIn0sImV4cCI6MTc4ODUwNjEyMSwiaWF0IjoxNzg4NTA0MzIxLCJpc3OiOiJmdXR1cmUubmV3cy9zaWduZXIiLCJqdGkiOiI0NmY5ODcxOS04NWI4LTQxMzctYmNlOS1kODJkZTc0MDk1ZTkiLCJuYmYiOjE3ODg1MDQzMjEsInN1YiI6ImZ1dHVyZS5uZXdzL2FjY2VzcyIsInVzZXJfaWQiOiIyN2YzYjM3MC1hODk4LTRjNGUtYmFmOS01MWUyYmZkZDY0OTciLCJ2ZXIiOiIxLjAifQ."
# #     "mNFtNyx4xiGaiVg5dTpz3uIhbFWOhoLDtKmlhkPuvIlkmlcg318Rk9tRPPzkHzTuMHs5D1OXNe39cZ9i8kQKtg"
# # )

# # COOKIE_HEADER = (
# #     "g_state={\"i_l\":0,\"i_ll\":1788484208732,\"i_b\":\"wk5OTPgj7BoVuNwAd0ClXEq7mL7gPKrKCD/lhRyerYs\",\"i_e\":{\"enable_itp_optimization\":24},\"i_et\":1788484208732}; "
# #     "_did=5fe91862fcbb550a803a1285e00e31f4; "
# #     "_wt=AWqjVPlFKITiU0I6ahcLP8AlnBJ9FuLQHco8nwk; "
# #     "_csrf=n0dPbqGImaBOI1dhun68szyw1ltfEwRE; "
# #     "sid=future%7C9d8420b6af99c7499986585b1726c1fa; "
# #     "_ga_UGLVBMV4Z0=GS1.2.1788504321678711.c8b0262b9a7b532751492668dc3d263e.17LRYzoxTt3Jqs%2BObq2Isg%3D%3D.UQc5rUKUnyt63T9dky4jEw%3D%3D.wplYKqUtb9PXKEU9wFrGZA%3D%3D.RTzfgIXeTAd6KgvT7gE2qg%3D%3D; "
# #     "cf_clearance=YOUR_CF_CLEARANCE_COOKIE_HERE"
# #     "__cf_bm=tsF9vP8DqZxEU0bPQg1CZB8zeNdhHr0t42oADDLRD7o-1788505831.0206115-1.0.1.1-4HdY6j7xlr4aMaLVJHy9f2PXPxGACQcMRWb6rMaABBFM1GNenMND4IqFmSDNRzIP52hkY1FCZDrYFOANTLB8t9VILozM3K_ldCLETdM39z2z5n1bsHkkHS1miNqo00.I"
# # )

# # USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/152.0.0.0 Safari/537.36"

# # BASE_PARAMS = (
# #     "device_id=bc44baf3-608a-4f39-877c-1baf4ad99419"
# #     "&fp_did=unknown"
# #     "&client_id=future_web_20260902-1475-6b019bd"
# #     "&from_app=future-web"
# #     "&app_ver=20260902-1475-6b019bd"
# #     "&tz_name=America%2FToronto"
# #     "&tz_offset=-14400"
# #     "&app_lang=en-US"
# #     "&os=web"
# #     "&worker=0"
# # )

# # M_PROFILE_WORKERS = 4
# # PORT = 6236
# # MIN_7D_PNL_USD = 2000.0
# # API_TIMEOUT_SEC = 6.0

# # FILE_DISCOVERED_WALLETS = "discovered_wallets.txt"
# # FILE_ANALYTICS = "traders_analytics.json"
# # FILE_ALL_EVALUATIONS = "all_evaluations.json"
# # FILE_SEEN_WALLETS_JSON = "seen_wallets.json"
# # FILE_SEEN_WALLETS_TXT = "seen_wallets.txt"
# # FILE_FETCHED_WALLETS_TXT = "fetched_wallet.txt"

# # FILE_LIVE_TRADES = "live_trades.json"
# # FILE_HEARTBEATS = "heartbeats.json"
# # FILE_LOGS = "system_logs.json"

# # START_TIME = time.time()
# # socket.setdefaulttimeout(6.0)

# # # ===========================================================================
# # # DISK HELPERS
# # # ===========================================================================
# # def safe_read_json_sync(filepath: str, default: Any) -> Any:
# #     if not os.path.exists(filepath):
# #         return default
# #     try:
# #         with open(filepath, 'r', encoding='utf-8') as f:
# #             return json.load(f)
# #     except Exception:
# #         return default

# # def safe_write_json_sync(filepath: str, data: Any):
# #     try:
# #         tmp_path = filepath + ".tmp"
# #         with open(tmp_path, 'w', encoding='utf-8') as f:
# #             json.dump(data, f, indent=2)
# #         os.replace(tmp_path, filepath)
# #     except Exception as e:
# #         print(f"❌ Disk write error for {filepath}: {e}", file=sys.stderr)

# # def safe_read_lines_set(filepath: str) -> Set[str]:
# #     if not os.path.exists(filepath):
# #         return set()
# #     try:
# #         with open(filepath, 'r', encoding='utf-8') as f:
# #             return set(line.strip().lower() for line in f if line.strip())
# #     except Exception:
# #         return set()

# # def safe_append_line_sync(filepath: str, line: str):
# #     try:
# #         with open(filepath, 'a', encoding='utf-8') as f:
# #             f.write(line.strip().lower() + '\n')
# #     except Exception as e:
# #         print(f"❌ Text file append error for {filepath}: {e}", file=sys.stderr)

# # def safe_write_lines_sync(filepath: str, items: Set[str] | List[str]):
# #     try:
# #         tmp_path = filepath + ".tmp"
# #         with open(tmp_path, 'w', encoding='utf-8') as f:
# #             for item in sorted(list(items)):
# #                 f.write(item.strip().lower() + '\n')
# #         os.replace(tmp_path, filepath)
# #     except Exception as e:
# #         print(f"❌ Text file write error for {filepath}: {e}", file=sys.stderr)

# # # ===========================================================================
# # # SHARED STATE ENGINE
# # # ===========================================================================
# # class SharedState:
# #     def __init__(self):
# #         self.lock = threading.Lock()
# #         self.seen_wallets: Set[str] = set()
# #         self.fetched_wallets: Set[str] = set()
# #         self.favorite_wallets: Set[str] = set()
# #         self.analyzed_db: Dict[str, Dict[str, Any]] = {}
# #         self.all_evaluations_db: Dict[str, Dict[str, Any]] = {}
# #         self.live_trades_feed: List[Dict[str, Any]] = []
# #         self.queue: Optional[asyncio.Queue] = None
# #         self.system_logs = deque(maxlen=100)
# #         self.heartbeats: Dict[str, float] = {}

# #     def sync_fetched_wallets_from_disk(self):
# #         with self.lock:
# #             if not os.path.exists(FILE_FETCHED_WALLETS_TXT) and not os.path.exists("fetched_wallets.txt"):
# #                 if len(self.fetched_wallets) > 0:
# #                     self.fetched_wallets.clear()
# #                     self.log("DiskSync", "🗑️ 'fetched_wallet.txt' missing on disk! Memory reset.")
# #             else:
# #                 disk_fetched = safe_read_lines_set(FILE_FETCHED_WALLETS_TXT)
# #                 disk_fetched.update(safe_read_lines_set("fetched_wallets.txt"))
# #                 self.fetched_wallets = disk_fetched

# #     def mark_wallet_seen(self, wallet_address: str):
# #         w_clean = wallet_address.strip().lower()
# #         if not w_clean.startswith("0x") or len(w_clean) != 42:
# #             return
# #         with self.lock:
# #             self.seen_wallets.add(w_clean)
# #         safe_append_line_sync(FILE_SEEN_WALLETS_TXT, w_clean)

# #     def mark_wallet_fetched(self, wallet_address: str):
# #         w_clean = wallet_address.strip().lower()
# #         if not w_clean.startswith("0x") or len(w_clean) != 42:
# #             return
# #         with self.lock:
# #             self.fetched_wallets.add(w_clean)
# #         safe_append_line_sync(FILE_FETCHED_WALLETS_TXT, w_clean)

# #     def is_wallet_rejected_or_filtered(self, wallet_address: str) -> Tuple[bool, str]:
# #         w_clean = wallet_address.strip().lower()
# #         self.sync_fetched_wallets_from_disk()

# #         with self.lock:
# #             if w_clean in self.favorite_wallets:
# #                 return True, "Already in Favorites"
# #             if w_clean in self.seen_wallets:
# #                 return True, "Already in Seen Wallets"
# #             if w_clean in self.fetched_wallets:
# #                 return True, "Already in Fetched Wallets"

# #         return False, ""

# #     def update_heartbeat(self, component_name: str):
# #         with self.lock:
# #             self.heartbeats[component_name] = round(time.time(), 2)

# #     def log(self, location: str, message: str, is_error: bool = False, is_accept: bool = False):
# #         t_str = time.strftime('%H:%M:%S')
# #         prefix = "❌ ERROR" if is_error else ("🔥 ACCEPT" if is_accept else "ℹ️ INFO")
# #         entry = f"[{t_str}] [{prefix}] [{location}] {message}"

# #         with self.lock:
# #             self.system_logs.appendleft(entry)

# #         if is_error:
# #             print(f"\033[91m{entry}\033[0m", file=sys.stderr)
# #         elif is_accept:
# #             print(f"\033[92m\033[1m{entry}\033[0m")
# #         else:
# #             print(f"\033[96m{entry}\033[0m")

# #     def load_from_disk(self):
# #         with self.lock:
# #             seen_json = safe_read_json_sync(FILE_SEEN_WALLETS_JSON, [])
# #             seen_txt = safe_read_lines_set(FILE_SEEN_WALLETS_TXT)
# #             self.seen_wallets = set(w.lower() for w in seen_json if isinstance(w, str)).union(seen_txt)

# #             self.fetched_wallets = safe_read_lines_set(FILE_FETCHED_WALLETS_TXT)
# #             if os.path.exists("fetched_wallets.txt"):
# #                 self.fetched_wallets.update(safe_read_lines_set("fetched_wallets.txt"))

# #             analytics_list = safe_read_json_sync(FILE_ANALYTICS, [])
# #             self.analyzed_db = {x['wallet_address']: x for x in analytics_list if isinstance(x, dict) and 'wallet_address' in x}

# #             evals_list = safe_read_json_sync(FILE_ALL_EVALUATIONS, [])
# #             self.all_evaluations_db = {x['wallet_address']: x for x in evals_list if isinstance(x, dict) and 'wallet_address' in x}

# #             trades_list = safe_read_json_sync(FILE_LIVE_TRADES, [])
# #             self.live_trades_feed = [t for t in trades_list if isinstance(t, dict)]

# #             loaded_hbs = safe_read_json_sync(FILE_HEARTBEATS, {})
# #             self.heartbeats = loaded_hbs if isinstance(loaded_hbs, dict) else {}

# #             logs_list = safe_read_json_sync(FILE_LOGS, [])
# #             if isinstance(logs_list, list):
# #                 self.system_logs = deque([l for l in logs_list if isinstance(l, str)], maxlen=100)

# #     def save_to_disk(self):
# #         with self.lock:
# #             seen_list = list(self.seen_wallets)
# #             fetched_list = list(self.fetched_wallets)
# #             analytics_list = list(self.analyzed_db.values())
# #             evals_list = list(self.all_evaluations_db.values())
# #             trades_list = list(self.live_trades_feed)
# #             heartbeats_dict = dict(self.heartbeats)
# #             logs_list = list(self.system_logs)

# #         safe_write_json_sync(FILE_SEEN_WALLETS_JSON, seen_list)
# #         safe_write_lines_sync(FILE_SEEN_WALLETS_TXT, seen_list)
# #         safe_write_lines_sync(FILE_FETCHED_WALLETS_TXT, fetched_list)
# #         safe_write_json_sync(FILE_ANALYTICS, analytics_list)
# #         safe_write_json_sync(FILE_ALL_EVALUATIONS, evals_list)
# #         safe_write_json_sync(FILE_LIVE_TRADES, trades_list)
# #         safe_write_json_sync(FILE_HEARTBEATS, heartbeats_dict)
# #         safe_write_json_sync(FILE_LOGS, logs_list)

# # STATE = SharedState()

# # # ===========================================================================
# # # HTTP REST API ENGINE
# # # ===========================================================================
# # def get_exact_headers():
# #     return {
# #         "accept": "application/json, text/plain, */*",
# #         "accept-language": "en-US,en;q=0.9",
# #         "user-agent": USER_AGENT,
# #         "authorization": AUTHORIZATION_BEARER,
# #         "cookie": COOKIE_HEADER,
# #         "referer": "https://future.news/",
# #         "origin": "https://future.news",
# #     }

# # def fetch_future_news_api_sync(url: str, timeout: float = API_TIMEOUT_SEC, max_retries: int = 3) -> Optional[dict]:
# #     headers = get_exact_headers()
# #     for attempt in range(1, max_retries + 1):
# #         try:
# #             req = urllib.request.Request(url, headers=headers)
# #             with urllib.request.urlopen(req, timeout=timeout) as resp:
# #                 if resp.status == 200:
# #                     raw_text = resp.read().decode('utf-8')
# #                     return json.loads(raw_text)
# #         except urllib.error.HTTPError as e:
# #             if e.code in [401, 403]:
# #                 STATE.log("API_Fetch", f"❌ Auth HTTP Error {e.code} on {url[:65]}...", is_error=True)
# #                 return None
# #         except Exception as e:
# #             pass

# #         if attempt < max_retries:
# #             time.sleep(0.3 * attempt)

# #     return None

# # async def fetch_future_news_api(url: str, timeout: float = API_TIMEOUT_SEC, max_retries: int = 3) -> Optional[dict]:
# #     return await asyncio.to_thread(fetch_future_news_api_sync, url, timeout, max_retries)

# # async def verify_credentials_or_crash():
# #     url = f"https://future.news/pf/api/v1/wallet/0x3048d65321be3497164cdfc2996f94f98a2e7537/profit_stat/7d?{BASE_PARAMS}"
# #     STATE.log("AuthCheck", "🧪 Verifying Future.News Auth Bearer token & Cloudflare cookies...")

# #     res = await fetch_future_news_api(url, timeout=6.0, max_retries=2)

# #     if not res or not isinstance(res, dict) or res.get('code') != 0:
# #         err_msg = (
# #             "\n"
# #             "========================================================================================\n"
# #             "❌ CRITICAL ERROR: FUTURE.NEWS AUTH TOKEN OR CLOUDFLARE COOKIES ARE EXPIRED/INVALID!\n"
# #             "👉 PLEASE COPY NEW 'AUTHORIZATION_BEARER' AND 'COOKIE_HEADER' AT THE TOP OF THIS SCRIPT!\n"
# #             "========================================================================================\n"
# #         )
# #         print(f"\033[91m\033[1m{err_msg}\033[0m", file=sys.stderr)
# #         STATE.log("AuthCheck", "❌ FATAL: Auth token or cookies expired!", is_error=True)
# #         sys.exit(1)

# #     STATE.log("AuthCheck", "✅ Future.News Auth Bearer token & Cloudflare cookies VERIFIED WORKING!", is_accept=True)

# # # ===========================================================================
# # # DISCOVERED WALLETS FILE MONITOR
# # # ===========================================================================
# # async def file_monitor_task():
# #     """Continuously monitors discovered_wallets.txt and enqueues new addresses."""
# #     STATE.log("FileMonitor", f"Monitoring '{FILE_DISCOVERED_WALLETS}' for newly discovered wallets...")
# #     processed_in_session = set()

# #     while True:
# #         try:
# #             STATE.update_heartbeat("file_monitor")
# #             if os.path.exists(FILE_DISCOVERED_WALLETS):
# #                 candidates = safe_read_lines_set(FILE_DISCOVERED_WALLETS)
# #                 new_candidates = []

# #                 for w in candidates:
# #                     if w not in processed_in_session:
# #                         processed_in_session.add(w)
# #                         should_skip, _ = STATE.is_wallet_rejected_or_filtered(w)
# #                         if not should_skip:
# #                             new_candidates.append(w)

# #                 if new_candidates:
# #                     for w in new_candidates:
# #                         if STATE.queue is not None:
# #                             STATE.queue.put_nowait(w)
# #                     STATE.log("FileMonitor", f"⚡ [ENQUEUED] Found {len(new_candidates)} NEW candidate wallets from file! (Pending: {STATE.queue.qsize()})")

# #         except Exception as e:
# #             STATE.log("FileMonitor", f"File monitor exception: {e}", is_error=True)

# #         await asyncio.sleep(0.5)

# # # ===========================================================================
# # # PROFILE EVALUATOR WORKERS (M=4)
# # # ===========================================================================
# # class DirectProfileFetcher:
# #     async def evaluate_wallet_stat(self, wallet_address: str, worker_id: int) -> Optional[Dict[str, Any]]:
# #         wallet_url = f"https://future.news/pf/api/v1/wallet/{wallet_address}/profit_stat/7d?{BASE_PARAMS}"

# #         def _record_eval(status: str, reason: str, total_profit=0.0, pnl_7d=0.0, profit_factor=0.0, win_rate=0.0, max_dd=0.0, pseudonym=""):
# #             eval_record = {
# #                 "wallet_address": wallet_address,
# #                 "pseudonym": pseudonym or wallet_address[:8],
# #                 "status": status,
# #                 "rejection_reason": reason,
# #                 "all_time_pnl": round(total_profit, 2),
# #                 "pnl_7d": round(pnl_7d, 2),
# #                 "profit_factor": round(profit_factor, 2),
# #                 "win_rate_pct": round(win_rate, 1),
# #                 "max_drawdown_usd": round(max_dd, 2),
# #                 "evaluated_at": int(time.time())
# #             }
# #             with STATE.lock:
# #                 STATE.all_evaluations_db[wallet_address] = eval_record

# #         res = await fetch_future_news_api(wallet_url, timeout=API_TIMEOUT_SEC, max_retries=3)

# #         if not res:
# #             STATE.log("ProfileFetcher", f"⚠️ Transient network error for {wallet_address[:8]}. Re-queueing...", is_error=True)
# #             return None

# #         STATE.mark_wallet_fetched(wallet_address)

# #         if not isinstance(res, dict) or res.get('code') != 0:
# #             _record_eval("REJECTED", "Non-zero status code or invalid response")
# #             return {"status": "REJECTED"}

# #         stat_data = res.get('data', {})
# #         total_profit = float(stat_data.get('total_profit', 0) or 0.0)
# #         pnl_7d = float(stat_data.get('realized_profit_period', 0) or 0.0)
# #         profit_factor = float(stat_data.get('profit_factor', 0) or 0.0)
# #         win_rate_raw = float(stat_data.get('win_rate', 0) or 0.0)
# #         win_rate = win_rate_raw * 100.0 if win_rate_raw <= 1.0 else win_rate_raw
# #         max_dd = float(stat_data.get('max_drawdown', 0) or 0.0)
# #         pseudonym = stat_data.get('pseudonym') or stat_data.get('name') or wallet_address[:8]
# #         tags = stat_data.get('tags', [])

# #         STATE.log("ProfileFetcher", f"🎯 [STAT RECEIVED] {wallet_address[:8]} ({pseudonym}): Total PnL=${total_profit:,.2f}, 7D PnL=${pnl_7d:,.2f}, PF={profit_factor:.2f}")

# #         # STALLION QUALIFICATION FILTERS
# #         if total_profit <= 0.0:
# #             reason = f"All-Time Total PnL (${total_profit:,.2f}) <= $0"
# #             _record_eval("REJECTED", reason, total_profit, pnl_7d, profit_factor, win_rate, max_dd, pseudonym)
# #             return {"status": "REJECTED"}

# #         if profit_factor < 1.09:
# #             reason = f"Profit Factor ({profit_factor:.2f}) < 1.09"
# #             _record_eval("REJECTED", reason, total_profit, pnl_7d, profit_factor, win_rate, max_dd, pseudonym)
# #             return {"status": "REJECTED"}

# #         if pnl_7d < MIN_7D_PNL_USD:
# #             reason = f"7D Realized PnL (${pnl_7d:,.2f}) < ${MIN_7D_PNL_USD:,.2f}"
# #             _record_eval("REJECTED", reason, total_profit, pnl_7d, profit_factor, win_rate, max_dd, pseudonym)
# #             return {"status": "REJECTED"}

# #         profile = {
# #             "wallet_address": wallet_address,
# #             "pseudonym": pseudonym,
# #             "all_time_pnl": round(total_profit, 2),
# #             "pnl_7d": round(pnl_7d, 2),
# #             "profit_factor": round(profit_factor, 2),
# #             "win_rate_pct": round(win_rate, 1),
# #             "max_drawdown_usd": round(max_dd, 2),
# #             "tags": tags,
# #             "analyzed_at": int(time.time()),
# #             "status": "ACCEPTED"
# #         }

# #         _record_eval("ACCEPTED", "Passed All Criteria", total_profit, pnl_7d, profit_factor, win_rate, max_dd, pseudonym)
# #         STATE.log("FilterCheck", f"ACCEPTED STALLION {pseudonym} ({wallet_address[:8]}): 7D PnL=${pnl_7d:,.2f}, Total PnL=${total_profit:,.2f}, PF={profit_factor:.2f}", is_accept=True)
# #         return profile

# # class FetcherEngine:
# #     def __init__(self):
# #         self.evaluator = DirectProfileFetcher()

# #     async def heartbeat_loop(self):
# #         while True:
# #             STATE.update_heartbeat("fetcher")
# #             await asyncio.sleep(2.0)

# #     async def worker_task(self, worker_id: int):
# #         STATE.log("WorkerPool", f"Worker #{worker_id} started.")
# #         while True:
# #             if STATE.queue is None:
# #                 await asyncio.sleep(0.1)
# #                 continue

# #             wallet_address = await STATE.queue.get()

# #             try:
# #                 q_rem = STATE.queue.qsize()
# #                 STATE.log("WorkerPool", f"⏳ Worker #{worker_id} evaluating {wallet_address[:10]}... (Queue Remaining: {q_rem})")
# #                 profile = await self.evaluator.evaluate_wallet_stat(wallet_address, worker_id)
# #                 if profile and profile.get('status') == "ACCEPTED":
# #                     with STATE.lock:
# #                         STATE.analyzed_db[wallet_address] = profile
# #                 elif profile is None:
# #                     await asyncio.sleep(1.0)
# #                     if STATE.queue is not None:
# #                         STATE.queue.put_nowait(wallet_address)

# #             except Exception as e:
# #                 STATE.log("WorkerPool", f"Worker #{worker_id} error on {wallet_address[:10]}: {e}", is_error=True)
# #             finally:
# #                 STATE.queue.task_done()
# #                 await asyncio.sleep(0.1)

# #     async def run(self):
# #         STATE.log("FetcherEngine", f"Direct Profile Fetcher Engine Started ({M_PROFILE_WORKERS} Parallel Workers).")
# #         hb_task = asyncio.create_task(self.heartbeat_loop())
# #         workers = [asyncio.create_task(self.worker_task(i)) for i in range(M_PROFILE_WORKERS)]
# #         await asyncio.gather(hb_task, *workers)

# # # ===========================================================================
# # # HTTP DASHBOARD SERVER
# # # ===========================================================================
# # HTML_TEMPLATE = """<!DOCTYPE html>
# # <html lang="en" class="dark">
# # <head>
# #     <meta charset="UTF-8">
# #     <title>Future.News BTC 5M Quant Stallions Radar</title>
# #     <script src="https://cdn.tailwindcss.com"></script>
# #     <link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;600;700&family=Inter:wght@400;600;800&display=swap" rel="stylesheet">
# #     <style>
# #         body { font-family: 'Inter', sans-serif; background-color: #050508; }
# #         .font-mono { font-family: 'JetBrains Mono', monospace; }
# #     </style>
# # </head>
# # <body class="bg-black text-zinc-100 min-h-screen p-6">
# #     <div class="max-w-7xl mx-auto space-y-6">
# #         <div class="bg-zinc-900/80 border border-zinc-800 rounded-2xl p-6">
# #             <h1 class="text-2xl font-extrabold text-cyan-400 font-mono">POLYMARKET BTC 5M QUANT STALLIONS (API DASHBOARD)</h1>
# #             <p class="text-xs text-zinc-400 mt-1 font-mono">Real-time profile evaluations fed by selenium_wallet_scraper.py</p>
# #             <div class="grid grid-cols-4 gap-4 mt-4 font-mono text-center">
# #                 <div class="bg-black/60 p-3 rounded-xl border border-zinc-800"><div class="text-[10px] text-zinc-500">UPTIME</div><div id="stat-uptime" class="text-sm font-bold text-cyan-400">0s</div></div>
# #                 <div class="bg-black/60 p-3 rounded-xl border border-zinc-800"><div class="text-[10px] text-zinc-500">DISCOVERED</div><div id="stat-wallets" class="text-sm font-bold text-yellow-400">0</div></div>
# #                 <div class="bg-black/60 p-3 rounded-xl border border-zinc-800"><div class="text-[10px] text-zinc-500">PENDING QUEUE</div><div id="stat-pending" class="text-sm font-bold text-blue-400">0</div></div>
# #                 <div class="bg-black/60 p-3 rounded-xl border border-zinc-800"><div class="text-[10px] text-zinc-500">STALLIONS</div><div id="stat-analyzed" class="text-sm font-bold text-emerald-400">0</div></div>
# #             </div>
# #         </div>

# #         <div class="bg-zinc-900/80 border border-zinc-800 rounded-2xl p-6">
# #             <h2 class="text-lg font-bold text-emerald-400 font-mono mb-4">🏆 Qualified Quant Stallions Leaderboard</h2>
# #             <table class="w-full text-left font-mono text-xs">
# #                 <thead><tr class="border-b border-zinc-800 text-zinc-500 py-2"><th class="py-2">Rank</th><th>Trader Pseudonym / Address</th><th class="text-right">7D PnL ($)</th><th class="text-right">All-Time PnL ($)</th><th class="text-center">Profit Factor</th><th class="text-center">Win Rate</th></tr></thead>
# #                 <tbody id="leaderboard-body" class="divide-y divide-zinc-800/40"><tr><td colspan="6" class="py-8 text-center text-zinc-600">Evaluating candidate profiles...</td></tr></tbody>
# #             </table>
# #         </div>
# #     </div>

# #     <script>
# #         function processPayload(data) {
# #             document.getElementById('stat-uptime').innerText = data.stats.uptime + 's';
# #             document.getElementById('stat-wallets').innerText = data.stats.discovered_wallets;
# #             document.getElementById('stat-pending').innerText = data.stats.queue_pending;
# #             document.getElementById('stat-analyzed').innerText = data.stats.analyzed_profiles;

# #             const lbBody = document.getElementById('leaderboard-body');
# #             if (data.leaderboard && data.leaderboard.length > 0) {
# #                 lbBody.innerHTML = data.leaderboard.map((p, idx) => `
# #                     <tr class="hover:bg-zinc-800/50 py-3">
# #                         <td class="py-3 font-bold text-purple-400">#${idx + 1}</td>
# #                         <td class="font-bold text-cyan-300">${p.pseudonym} <span class="text-[10px] text-zinc-500">(${p.wallet_address.substring(0,8)}...)</span></td>
# #                         <td class="text-right font-extrabold text-emerald-400">+$${p.pnl_7d.toLocaleString()}</td>
# #                         <td class="text-right font-bold text-emerald-300">+$${p.all_time_pnl.toLocaleString()}</td>
# #                         <td class="text-center font-bold text-emerald-400">${p.profit_factor.toFixed(2)}</td>
# #                         <td class="text-center text-zinc-300">${p.win_rate_pct.toFixed(1)}%</td>
# #                     </tr>
# #                 `).join('');
# #             }
# #         }

# #         const evtSource = new EventSource("/api/stream");
# #         evtSource.onmessage = e => { processPayload(JSON.parse(e.data)); };
# #     </script>
# # </body>
# # </html>
# # """

# # class ThreadedHTTPServer(ThreadingMixIn, HTTPServer):
# #     daemon_threads = True
# #     allow_reuse_address = True

# # class DashboardHTTPRequestHandler(BaseHTTPRequestHandler):
# #     def log_message(self, format, *args): return

# #     def get_serialized_state_payload(self) -> str:
# #         STATE.update_heartbeat("web_server")
# #         with STATE.lock:
# #             analytics = list(STATE.analyzed_db.values())
# #             all_evals = list(STATE.all_evaluations_db.values())
# #             seen_wallets = list(STATE.seen_wallets)
# #             q_size = STATE.queue.qsize() if STATE.queue is not None else 0

# #         payload = {
# #             "stats": {
# #                 "uptime": round(time.time() - START_TIME, 1),
# #                 "discovered_wallets": len(seen_wallets),
# #                 "queue_pending": q_size,
# #                 "analyzed_profiles": len(analytics),
# #                 "total_evaluated": len(all_evals),
# #             },
# #             "leaderboard": sorted(analytics, key=lambda x: (x.get('pnl_7d', 0), x.get('all_time_pnl', 0)), reverse=True),
# #             "logs": list(STATE.system_logs)
# #         }
# #         return json.dumps(payload)

# #     def do_GET(self):
# #         try:
# #             if self.path in ['/', '/index.html']:
# #                 self.send_response(200)
# #                 self.send_header('Content-Type', 'text/html; charset=utf-8')
# #                 self.end_headers()
# #                 self.wfile.write(HTML_TEMPLATE.encode('utf-8'))
# #             elif self.path == '/api/stream':
# #                 self.send_response(200)
# #                 self.send_header('Content-Type', 'text/event-stream')
# #                 self.send_header('Cache-Control', 'no-cache')
# #                 self.send_header('Connection', 'keep-alive')
# #                 self.end_headers()
# #                 while True:
# #                     self.wfile.write(f"data: {self.get_serialized_state_payload()}\n\n".encode('utf-8'))
# #                     self.wfile.flush()
# #                     time.sleep(0.5)
# #         except Exception:
# #             pass

# # async def background_persister():
# #     while True:
# #         await asyncio.sleep(10.0)
# #         STATE.save_to_disk()

# # def start_web_server():
# #     server_address = ('0.0.0.0', PORT)
# #     httpd = ThreadedHTTPServer(server_address, DashboardHTTPRequestHandler)
# #     print(f"\n🚀 Evaluator Dashboard running at: http://localhost:{PORT}")
# #     httpd.serve_forever()

# # async def main_engine():
# #     STATE.queue = asyncio.Queue()
# #     STATE.load_from_disk()

# #     await verify_credentials_or_crash()

# #     persister_task = asyncio.create_task(background_persister())
# #     monitor_task = asyncio.create_task(file_monitor_task())
# #     fetcher = FetcherEngine()
# #     fetcher_task = asyncio.create_task(fetcher.run())

# #     await asyncio.gather(persister_task, monitor_task, fetcher_task)

# # if __name__ == '__main__':
# #     try:
# #         server_thread = threading.Thread(target=start_web_server, daemon=True)
# #         server_thread.start()
# #         time.sleep(0.5)
# #         webbrowser.open(f"http://localhost:{PORT}")
# #         asyncio.run(main_engine())
# #     except KeyboardInterrupt:
# #         print("\nSaving data and shutting down...")
# #         STATE.save_to_disk()
# #         sys.exit(0)


# #!/ execution/env python3
# """
# FUTURE.NEWS BTC 5M QUANT STALLIONS EVALUATOR & FULL DASHBOARD (PORT 6236)
# ==========================================================================
#  - ZERO SELENIUM DEPENDENCIES. Lightweight, pure REST API execution engine.
#  - Continuously monitors 'discovered_wallets.txt' for new candidate addresses.
#  - Evaluates candidates across M=4 Parallel Workers using REST API & Hardcoded Cookies.
#  - Filters qualified "Stallions" (7D PnL >= $2,000, Profit Factor >= 1.09, All-Time PnL > $0).
#  - Full Rich SSE Web Dashboard Stream (/api/stream) on Port 6236 with Modal & Live Feed.
# """

# import asyncio
# import json
# import os
# import sys
# import time
# import socket
# import urllib.request
# import urllib.error
# import urllib.parse
# import traceback
# import webbrowser
# import threading
# from datetime import datetime, timezone, timedelta
# from http.server import HTTPServer, BaseHTTPRequestHandler
# from socketserver import ThreadingMixIn
# from collections import deque
# from typing import Dict, List, Set, Any, Optional, Tuple

# try:
#     import zoneinfo
#     NY_TZ = zoneinfo.ZoneInfo("America/New_York")
# except Exception:
#     NY_TZ = timezone(timedelta(hours=-4))

# # ===========================================================================
# # 1. AUTHENTICATION, HEADERS & BASE PARAMETERS
# # ===========================================================================
# AUTHORIZATION_BEARER = (
#     "Bearer YOUR_FUTURE_NEWS_TOKEN_HERE"
#     "eyJhdWQiOiJmdXR1cmUubmV3cy9hY2Nlc3MiLCJkYXRhIjp7InVzZXJfaWQiOiIyN2YzYjM3MC1hODk4LTRjNGUtYmFmOS01MWUyYmZkZDY0OTciLCJjbGllbnRfaWQiOiJmdXR1cmUfd2ViXzIwMjYwOTAyLTE0NzUtNmIwMTliZCIsImRldmljZV9pZCI6ImJjNDRiYWYzLTYwOGEtNGYzOS08NzdjLTFiYWY0YWQ5UTQxOSIsImZhdGhlcl9pZCI6IjVkMzc0ZGU3LTM2OGMtNGFkNC1iYzQxLWE0YzQ1NWE0YTg4OSIsImZpbmdlcnByaW50IjoidjE2YTg5YzRmMTJlMGU0NDRlZmY0MTFmNGFlNmI0ZWY2NyIsImFwcCI6ImZ1dHVyZSIsInBsYXRmb3JtIjoid2ViIn0sImV4cCI6MTc4ODUwNjEyMSwiaWF0IjoxNzg4NTA0MzIxLCJpc3OiOiJmdXR1cmUubmV3cy9zaWduZXIiLCJqdGkiOiI0NmY5ODcxOS04NWI4LTQxMzctYmNlOS1kODJkZTc0MDk1ZTkiLCJuYmYiOjE3ODg1MDQzMjEsInN1YiI6ImZ1dHVyZS5uZXdzL2FjY2VzcyIsInVzZXJfaWQiOiIyN2YzYjM3MC1hODk4LTRjNGUtYmFmOS01MWUyYmZkZDY0OTciLCJ2ZXIiOiIxLjAifQ."
#     "mNFtNyx4xiGaiVg5dTpz3uIhbFWOhoLDtKmlhkPuvIlkmlcg318Rk9tRPPzkHzTuMHs5D1OXNe39cZ9i8kQKtg"
# )

# COOKIE_HEADER = (
#     "g_state={\"i_l\":0,\"i_ll\":1788484208732,\"i_b\":\"wk5OTPgj7BoVuNwAd0ClXEq7mL7gPKrKCD/lhRyerYs\",\"i_e\":{\"enable_itp_optimization\":24},\"i_et\":1788484208732}; "
#     "_did=5fe91862fcbb550a803a1285e00e31f4; "
#     "_wt=AWqjVPlFKITiU0I6ahcLP8AlnBJ9FuLQHco8nwk; "
#     "_csrf=n0dPbqGImaBOI1dhun68szyw1ltfEwRE; "
#     "sid=future%7C9d8420b6af99c7499986585b1726c1fa; "
#     "_ga_UGLVBMV4Z0=GS1.2.1788504321678711.c8b0262b9a7b532751492668dc3d263e.17LRYzoxTt3Jqs%2BObq2Isg%3D%3D.UQc5rUKUnyt63T9dky4jEw%3D%3D.wplYKqUtb9PXKEU9wFrGZA%3D%3D.RTzfgIXeTAd6KgvT7gE2qg%3D%3D; "
#     "cf_clearance=YOUR_CF_CLEARANCE_COOKIE_HERE"
#     "__cf_bm=tsF9vP8DqZxEU0bPQg1CZB8zeNdhHr0t42oADDLRD7o-1788505831.0206115-1.0.1.1-4HdY6j7xlr4aMaLVJHy9f2PXPxGACQcMRWb6rMaABBFM1GNenMND4IqFmSDNRzIP52hkY1FCZDrYFOANTLB8t9VILozM3K_ldCLETdM39z2z5n1bsHkkHS1miNqo00.I"
# )

# USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/152.0.0.0 Safari/537.36"

# BASE_PARAMS = (
#     "device_id=bc44baf3-608a-4f39-877c-1baf4ad99419"
#     "&fp_did=unknown"
#     "&client_id=future_web_20260902-1475-6b019bd"
#     "&from_app=future-web"
#     "&app_ver=20260902-1475-6b019bd"
#     "&tz_name=America%2FToronto"
#     "&tz_offset=-14400"
#     "&app_lang=en-US"
#     "&os=web"
#     "&worker=0"
# )

# M_PROFILE_WORKERS = 4
# PORT = 6236
# MIN_7D_PNL_USD = 2000.0
# API_TIMEOUT_SEC = 6.0

# FILE_DISCOVERED_WALLETS = "discovered_wallets.txt"
# FILE_ANALYTICS = "traders_analytics.json"
# FILE_ALL_EVALUATIONS = "all_evaluations.json"
# FILE_SEEN_WALLETS_JSON = "seen_wallets.json"
# FILE_SEEN_WALLETS_TXT = "seen_wallets.txt"
# FILE_FETCHED_WALLETS_TXT = "fetched_wallet.txt"

# FILE_LIVE_TRADES = "live_trades.json"
# FILE_HEARTBEATS = "heartbeats.json"
# FILE_LOGS = "system_logs.json"

# START_TIME = time.time()
# socket.setdefaulttimeout(6.0)

# # ===========================================================================
# # DISK READ / WRITE HELPERS
# # ===========================================================================
# def safe_read_json_sync(filepath: str, default: Any) -> Any:
#     if not os.path.exists(filepath):
#         return default
#     try:
#         with open(filepath, 'r', encoding='utf-8') as f:
#             return json.load(f)
#     except Exception:
#         return default

# def safe_write_json_sync(filepath: str, data: Any):
#     try:
#         tmp_path = filepath + ".tmp"
#         with open(tmp_path, 'w', encoding='utf-8') as f:
#             json.dump(data, f, indent=2)
#         os.replace(tmp_path, filepath)
#     except Exception as e:
#         print(f"❌ Disk write error for {filepath}: {e}", file=sys.stderr)

# def safe_read_lines_set(filepath: str) -> Set[str]:
#     if not os.path.exists(filepath):
#         return set()
#     try:
#         with open(filepath, 'r', encoding='utf-8') as f:
#             return set(line.strip().lower() for line in f if line.strip())
#     except Exception:
#         return set()

# def safe_append_line_sync(filepath: str, line: str):
#     try:
#         with open(filepath, 'a', encoding='utf-8') as f:
#             f.write(line.strip().lower() + '\n')
#     except Exception as e:
#         print(f"❌ Text file append error for {filepath}: {e}", file=sys.stderr)

# def safe_write_lines_sync(filepath: str, items: Set[str] | List[str]):
#     try:
#         tmp_path = filepath + ".tmp"
#         with open(tmp_path, 'w', encoding='utf-8') as f:
#             for item in sorted(list(items)):
#                 f.write(item.strip().lower() + '\n')
#         os.replace(tmp_path, filepath)
#     except Exception as e:
#         print(f"❌ Text file write error for {filepath}: {e}", file=sys.stderr)

# # ===========================================================================
# # TIME & WINDOW UTILITIES
# # ===========================================================================
# def get_ny_next_5m_expiry_ts() -> int:
#     now_ts = int(time.time())
#     return (now_ts // 300) * 300

# # ===========================================================================
# # GLOBAL SHARED STATE ENGINE
# # ===========================================================================
# class SharedState:
#     def __init__(self):
#         self.lock = threading.Lock()
#         self.seen_wallets: Set[str] = set()
#         self.fetched_wallets: Set[str] = set()
#         self.favorite_wallets: Set[str] = set()
#         self.analyzed_db: Dict[str, Dict[str, Any]] = {}
#         self.all_evaluations_db: Dict[str, Dict[str, Any]] = {}
#         self.live_trades_feed: List[Dict[str, Any]] = []
#         self.queue: Optional[asyncio.Queue] = None
#         self.system_logs = deque(maxlen=100)
#         self.heartbeats: Dict[str, float] = {}

#     def sync_fetched_wallets_from_disk(self):
#         with self.lock:
#             if not os.path.exists(FILE_FETCHED_WALLETS_TXT) and not os.path.exists("fetched_wallets.txt"):
#                 if len(self.fetched_wallets) > 0:
#                     self.fetched_wallets.clear()
#                     self.log("DiskSync", "🗑️ 'fetched_wallet.txt' missing on disk! Cache reset.")
#             else:
#                 disk_fetched = safe_read_lines_set(FILE_FETCHED_WALLETS_TXT)
#                 disk_fetched.update(safe_read_lines_set("fetched_wallets.txt"))
#                 self.fetched_wallets = disk_fetched

#     def mark_wallet_seen(self, wallet_address: str):
#         w_clean = wallet_address.strip().lower()
#         if not w_clean.startswith("0x") or len(w_clean) != 42:
#             return
#         with self.lock:
#             self.seen_wallets.add(w_clean)
#         safe_append_line_sync(FILE_SEEN_WALLETS_TXT, w_clean)

#     def mark_wallet_fetched(self, wallet_address: str):
#         w_clean = wallet_address.strip().lower()
#         if not w_clean.startswith("0x") or len(w_clean) != 42:
#             return
#         with self.lock:
#             self.fetched_wallets.add(w_clean)
#         safe_append_line_sync(FILE_FETCHED_WALLETS_TXT, w_clean)

#     def is_wallet_rejected_or_filtered(self, wallet_address: str) -> Tuple[bool, str]:
#         w_clean = wallet_address.strip().lower()
#         self.sync_fetched_wallets_from_disk()

#         with self.lock:
#             if w_clean in self.favorite_wallets:
#                 return True, "Already in Favorites"
#             if w_clean in self.seen_wallets:
#                 return True, "Already in Seen Wallets"
#             if w_clean in self.fetched_wallets:
#                 return True, "Already in Fetched Wallets"

#         return False, ""

#     def update_heartbeat(self, component_name: str):
#         with self.lock:
#             self.heartbeats[component_name] = round(time.time(), 2)

#     def log(self, location: str, message: str, is_error: bool = False, is_accept: bool = False):
#         t_str = time.strftime('%H:%M:%S')
#         prefix = "❌ ERROR" if is_error else ("🔥 ACCEPT" if is_accept else "ℹ️ INFO")
#         entry = f"[{t_str}] [{prefix}] [{location}] {message}"

#         with self.lock:
#             self.system_logs.appendleft(entry)

#         if is_error:
#             print(f"\033[91m{entry}\033[0m", file=sys.stderr)
#         elif is_accept:
#             print(f"\033[92m\033[1m{entry}\033[0m")
#         else:
#             print(f"\033[96m{entry}\033[0m")

#     def load_from_disk(self):
#         with self.lock:
#             seen_json = safe_read_json_sync(FILE_SEEN_WALLETS_JSON, [])
#             seen_txt = safe_read_lines_set(FILE_SEEN_WALLETS_TXT)
#             self.seen_wallets = set(w.lower() for w in seen_json if isinstance(w, str)).union(seen_txt)

#             self.fetched_wallets = safe_read_lines_set(FILE_FETCHED_WALLETS_TXT)
#             if os.path.exists("fetched_wallets.txt"):
#                 self.fetched_wallets.update(safe_read_lines_set("fetched_wallets.txt"))

#             analytics_list = safe_read_json_sync(FILE_ANALYTICS, [])
#             self.analyzed_db = {x['wallet_address']: x for x in analytics_list if isinstance(x, dict) and 'wallet_address' in x}

#             evals_list = safe_read_json_sync(FILE_ALL_EVALUATIONS, [])
#             self.all_evaluations_db = {x['wallet_address']: x for x in evals_list if isinstance(x, dict) and 'wallet_address' in x}

#             trades_list = safe_read_json_sync(FILE_LIVE_TRADES, [])
#             self.live_trades_feed = [t for t in trades_list if isinstance(t, dict)]

#             loaded_hbs = safe_read_json_sync(FILE_HEARTBEATS, {})
#             self.heartbeats = loaded_hbs if isinstance(loaded_hbs, dict) else {}

#             logs_list = safe_read_json_sync(FILE_LOGS, [])
#             if isinstance(logs_list, list):
#                 self.system_logs = deque([l for l in logs_list if isinstance(l, str)], maxlen=100)

#     def save_to_disk(self):
#         with self.lock:
#             seen_list = list(self.seen_wallets)
#             fetched_list = list(self.fetched_wallets)
#             analytics_list = list(self.analyzed_db.values())
#             evals_list = list(self.all_evaluations_db.values())
#             trades_list = list(self.live_trades_feed)
#             heartbeats_dict = dict(self.heartbeats)
#             logs_list = list(self.system_logs)

#         safe_write_json_sync(FILE_SEEN_WALLETS_JSON, seen_list)
#         safe_write_lines_sync(FILE_SEEN_WALLETS_TXT, seen_list)
#         safe_write_lines_sync(FILE_FETCHED_WALLETS_TXT, fetched_list)
#         safe_write_json_sync(FILE_ANALYTICS, analytics_list)
#         safe_write_json_sync(FILE_ALL_EVALUATIONS, evals_list)
#         safe_write_json_sync(FILE_LIVE_TRADES, trades_list)
#         safe_write_json_sync(FILE_HEARTBEATS, heartbeats_dict)
#         safe_write_json_sync(FILE_LOGS, logs_list)

# STATE = SharedState()

# # ===========================================================================
# # HTTP REST API ENGINE
# # ===========================================================================
# def get_exact_headers():
#     return {
#         "accept": "application/json, text/plain, */*",
#         "accept-language": "en-US,en;q=0.9",
#         "user-agent": USER_AGENT,
#         "authorization": AUTHORIZATION_BEARER,
#         "cookie": COOKIE_HEADER,
#         "referer": "https://future.news/",
#         "origin": "https://future.news",
#     }

# def fetch_future_news_api_sync(url: str, timeout: float = API_TIMEOUT_SEC, max_retries: int = 3) -> Optional[dict]:
#     headers = get_exact_headers()
#     for attempt in range(1, max_retries + 1):
#         try:
#             req = urllib.request.Request(url, headers=headers)
#             with urllib.request.urlopen(req, timeout=timeout) as resp:
#                 if resp.status == 200:
#                     raw_text = resp.read().decode('utf-8')
#                     return json.loads(raw_text)
#         except urllib.error.HTTPError as e:
#             if e.code in [401, 403]:
#                 STATE.log("API_Fetch", f"❌ Auth HTTP Error {e.code} on {url[:65]}...", is_error=True)
#                 return None
#         except Exception:
#             pass

#         if attempt < max_retries:
#             time.sleep(0.3 * attempt)

#     return None

# async def fetch_future_news_api(url: str, timeout: float = API_TIMEOUT_SEC, max_retries: int = 3) -> Optional[dict]:
#     return await asyncio.to_thread(fetch_future_news_api_sync, url, timeout, max_retries)

# async def verify_credentials_or_crash():
#     url = f"https://future.news/pf/api/v1/wallet/0x3048d65321be3497164cdfc2996f94f98a2e7537/profit_stat/7d?{BASE_PARAMS}"
#     STATE.log("AuthCheck", "🧪 Verifying Future.News Auth Bearer token & Cloudflare cookies...")

#     res = await fetch_future_news_api(url, timeout=6.0, max_retries=2)

#     if not res or not isinstance(res, dict) or res.get('code') != 0:
#         err_msg = (
#             "\n"
#             "========================================================================================\n"
#             "❌ CRITICAL ERROR: FUTURE.NEWS AUTH TOKEN OR CLOUDFLARE COOKIES ARE EXPIRED/INVALID!\n"
#             "👉 PLEASE COPY NEW 'AUTHORIZATION_BEARER' AND 'COOKIE_HEADER' AT THE TOP OF THIS SCRIPT!\n"
#             "========================================================================================\n"
#         )
#         print(f"\033[91m\033[1m{err_msg}\033[0m", file=sys.stderr)
#         STATE.log("AuthCheck", "❌ FATAL: Auth token or cookies expired!", is_error=True)
#         sys.exit(1)

#     STATE.log("AuthCheck", "✅ Future.News Auth Bearer token & Cloudflare cookies VERIFIED WORKING!", is_accept=True)

# # ===========================================================================
# # DISCOVERED WALLETS FILE MONITOR
# # ===========================================================================
# async def file_monitor_task():
#     """Continuously monitors discovered_wallets.txt and enqueues new addresses."""
#     STATE.log("FileMonitor", f"Monitoring '{FILE_DISCOVERED_WALLETS}' for newly discovered wallets...")
#     processed_in_session = set()

#     while True:
#         try:
#             STATE.update_heartbeat("file_monitor")
#             if os.path.exists(FILE_DISCOVERED_WALLETS):
#                 candidates = safe_read_lines_set(FILE_DISCOVERED_WALLETS)
#                 new_candidates = []

#                 for w in candidates:
#                     if w not in processed_in_session:
#                         processed_in_session.add(w)
#                         should_skip, _ = STATE.is_wallet_rejected_or_filtered(w)
#                         if not should_skip:
#                             new_candidates.append(w)

#                 if new_candidates:
#                     for w in new_candidates:
#                         if STATE.queue is not None:
#                             STATE.queue.put_nowait(w)
#                     STATE.log("FileMonitor", f"⚡ [ENQUEUED] Found {len(new_candidates)} NEW candidate wallets from file! (Pending: {STATE.queue.qsize()})")

#         except Exception as e:
#             STATE.log("FileMonitor", f"File monitor exception: {e}", is_error=True)

#         await asyncio.sleep(0.5)

# # ===========================================================================
# # PROFILE EVALUATOR WORKERS (M=4)
# # ===========================================================================
# class DirectProfileFetcher:
#     async def evaluate_wallet_stat(self, wallet_address: str, worker_id: int) -> Optional[Dict[str, Any]]:
#         wallet_url = f"https://future.news/pf/api/v1/wallet/{wallet_address}/profit_stat/7d?{BASE_PARAMS}"

#         def _record_eval(status: str, reason: str, total_profit=0.0, pnl_7d=0.0, profit_factor=0.0, win_rate=0.0, max_dd=0.0, pseudonym=""):
#             eval_record = {
#                 "wallet_address": wallet_address,
#                 "pseudonym": pseudonym or wallet_address[:8],
#                 "status": status,
#                 "rejection_reason": reason,
#                 "all_time_pnl": round(total_profit, 2),
#                 "pnl_7d": round(pnl_7d, 2),
#                 "profit_factor": round(profit_factor, 2),
#                 "win_rate_pct": round(win_rate, 1),
#                 "max_drawdown_usd": round(max_dd, 2),
#                 "evaluated_at": int(time.time())
#             }
#             with STATE.lock:
#                 STATE.all_evaluations_db[wallet_address] = eval_record

#         res = await fetch_future_news_api(wallet_url, timeout=API_TIMEOUT_SEC, max_retries=3)

#         if not res:
#             STATE.log("ProfileFetcher", f"⚠️ Transient network error for {wallet_address[:8]}. Re-queueing...", is_error=True)
#             return None

#         STATE.mark_wallet_fetched(wallet_address)

#         if not isinstance(res, dict) or res.get('code') != 0:
#             _record_eval("REJECTED", "Non-zero status code or invalid response")
#             return {"status": "REJECTED"}

#         stat_data = res.get('data', {})
#         total_profit = float(stat_data.get('total_profit', 0) or 0.0)
#         pnl_7d = float(stat_data.get('realized_profit_period', 0) or 0.0)
#         profit_factor = float(stat_data.get('profit_factor', 0) or 0.0)
#         win_rate_raw = float(stat_data.get('win_rate', 0) or 0.0)
#         win_rate = win_rate_raw * 100.0 if win_rate_raw <= 1.0 else win_rate_raw
#         max_dd = float(stat_data.get('max_drawdown', 0) or 0.0)
#         pseudonym = stat_data.get('pseudonym') or stat_data.get('name') or wallet_address[:8]
#         tags = stat_data.get('tags', [])

#         STATE.log("ProfileFetcher", f"🎯 [STAT RECEIVED] {wallet_address[:8]} ({pseudonym}): Total PnL=${total_profit:,.2f}, 7D PnL=${pnl_7d:,.2f}, PF={profit_factor:.2f}")

#         if total_profit <= 0.0:
#             reason = f"All-Time Total PnL (${total_profit:,.2f}) <= $0"
#             _record_eval("REJECTED", reason, total_profit, pnl_7d, profit_factor, win_rate, max_dd, pseudonym)
#             return {"status": "REJECTED"}

#         if profit_factor < 1.09:
#             reason = f"Profit Factor ({profit_factor:.2f}) < 1.09"
#             _record_eval("REJECTED", reason, total_profit, pnl_7d, profit_factor, win_rate, max_dd, pseudonym)
#             return {"status": "REJECTED"}

#         if pnl_7d < MIN_7D_PNL_USD:
#             reason = f"7D Realized PnL (${pnl_7d:,.2f}) < ${MIN_7D_PNL_USD:,.2f}"
#             _record_eval("REJECTED", reason, total_profit, pnl_7d, profit_factor, win_rate, max_dd, pseudonym)
#             return {"status": "REJECTED"}

#         profile = {
#             "wallet_address": wallet_address,
#             "pseudonym": pseudonym,
#             "all_time_pnl": round(total_profit, 2),
#             "pnl_7d": round(pnl_7d, 2),
#             "profit_factor": round(profit_factor, 2),
#             "win_rate_pct": round(win_rate, 1),
#             "max_drawdown_usd": round(max_dd, 2),
#             "tags": tags,
#             "analyzed_at": int(time.time()),
#             "status": "ACCEPTED"
#         }

#         _record_eval("ACCEPTED", "Passed All Criteria", total_profit, pnl_7d, profit_factor, win_rate, max_dd, pseudonym)
#         STATE.log("FilterCheck", f"ACCEPTED STALLION {pseudonym} ({wallet_address[:8]}): 7D PnL=${pnl_7d:,.2f}, Total PnL=${total_profit:,.2f}, PF={profit_factor:.2f}", is_accept=True)
#         return profile

# class FetcherEngine:
#     def __init__(self):
#         self.evaluator = DirectProfileFetcher()

#     async def heartbeat_loop(self):
#         while True:
#             STATE.update_heartbeat("fetcher")
#             await asyncio.sleep(2.0)

#     async def worker_task(self, worker_id: int):
#         STATE.log("WorkerPool", f"Worker #{worker_id} started.")
#         while True:
#             if STATE.queue is None:
#                 await asyncio.sleep(0.1)
#                 continue

#             wallet_address = await STATE.queue.get()

#             try:
#                 q_rem = STATE.queue.qsize()
#                 STATE.log("WorkerPool", f"⏳ Worker #{worker_id} evaluating {wallet_address[:10]}... (Queue Remaining: {q_rem})")
#                 profile = await self.evaluator.evaluate_wallet_stat(wallet_address, worker_id)
#                 if profile and profile.get('status') == "ACCEPTED":
#                     with STATE.lock:
#                         STATE.analyzed_db[wallet_address] = profile
#                 elif profile is None:
#                     await asyncio.sleep(1.0)
#                     if STATE.queue is not None:
#                         STATE.queue.put_nowait(wallet_address)

#             except Exception as e:
#                 STATE.log("WorkerPool", f"Worker #{worker_id} error on {wallet_address[:10]}: {e}", is_error=True)
#             finally:
#                 STATE.queue.task_done()
#                 await asyncio.sleep(0.1)

#     async def run(self):
#         STATE.log("FetcherEngine", f"Direct Profile Fetcher Engine Started ({M_PROFILE_WORKERS} Parallel Workers).")
#         hb_task = asyncio.create_task(self.heartbeat_loop())
#         workers = [asyncio.create_task(self.worker_task(i)) for i in range(M_PROFILE_WORKERS)]
#         await asyncio.gather(hb_task, *workers)

# # ===========================================================================
# # FULL DASHBOARD HTML TEMPLATE
# # ===========================================================================
# HTML_TEMPLATE = """<!DOCTYPE html>
# <html lang="en" class="dark">
# <head>
#     <meta charset="UTF-8">
#     <meta name="viewport" content="width=device-width, initial-scale=1.0">
#     <title>Future.News BTC 5M Quant Stallions Radar</title>
#     <script src="https://cdn.tailwindcss.com"></script>
#     <script>
#         tailwind.config = {
#             darkMode: 'class',
#             theme: {
#                 extend: {
#                     colors: {
#                         darkbg: '#050508',
#                         cardbg: '#0b0c10',
#                         cardborder: '#1b1d24'
#                     }
#                 }
#             }
#         }
#     </script>
#     <link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;600;700&family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet">
#     <style>
#         body { font-family: 'Inter', sans-serif; background-color: #050508; }
#         .font-mono { font-family: 'JetBrains Mono', monospace; }
#         .glow-emerald { box-shadow: 0 0 20px rgba(16, 185, 129, 0.15); }
#         .glow-cyan { box-shadow: 0 0 20px rgba(6, 182, 212, 0.15); }
#         .glow-purple { box-shadow: 0 0 20px rgba(168, 85, 247, 0.15); }

#         @keyframes pulseGlow {
#             0%, 100% { opacity: 0.8; transform: scale(1); }
#             50% { opacity: 1; transform: scale(1.05); }
#         }
#         .pulse-slow { animation: pulseGlow 3s infinite; }
#     </style>
# </head>
# <body class="bg-darkbg text-zinc-100 min-h-screen p-4 md:p-6 selection:bg-purple-500 selection:text-white">
#     <div class="max-w-7xl mx-auto space-y-6">

#         <!-- HEADER & BRANDING -->
#         <div class="relative overflow-hidden bg-cardbg/80 backdrop-blur-md border border-cardborder rounded-2xl p-6 glow-purple transition-all duration-300">
#             <div class="absolute -right-12 -top-12 w-60 h-60 bg-amber-500/10 rounded-full blur-3xl pointer-events-none"></div>
#             <div class="absolute -left-12 -bottom-12 w-60 h-60 bg-emerald-500/10 rounded-full blur-3xl pointer-events-none"></div>

#             <div class="flex flex-col md:flex-row md:items-center justify-between gap-6 relative z-10">
#                 <div>
#                     <div class="flex items-center space-x-3">
#                         <h1 class="text-2xl md:text-3xl font-extrabold bg-gradient-to-r from-amber-400 via-cyan-400 to-purple-500 bg-clip-text text-transparent tracking-tight">
#                             POLYMARKET BTC 5M QUANT STALLIONS
#                         </h1>
#                         <span class="inline-flex items-center px-3 py-1 rounded-full text-xs font-bold bg-amber-500/10 text-amber-400 border border-amber-500/30 glow-emerald">
#                             <span class="w-2 h-2 rounded-full bg-amber-400 mr-2 pulse-slow"></span>
#                             SSE STREAMING RADAR LIVE
#                         </span>
#                     </div>
#                     <div class="flex items-center gap-3 text-xs text-zinc-400 mt-2 font-mono">
#                         <span class="text-purple-300 bg-purple-500/10 px-2 py-0.5 rounded border border-purple-500/20">
#                             Active Market Window: <strong id="window-time" class="text-white">--:--:--</strong>
#                         </span>
#                         <span class="text-amber-300 bg-amber-500/10 px-2 py-0.5 rounded border border-amber-500/20">
#                             Expiry Countdown: <strong id="window-timer" class="text-amber-400">0m 00s</strong>
#                         </span>
#                     </div>
#                 </div>

#                 <!-- SYSTEM METRICS -->
#                 <div class="grid grid-cols-2 sm:grid-cols-6 gap-3 font-mono text-center">
#                     <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3 hover:border-cyan-500/40 transition">
#                         <div class="text-[10px] text-zinc-500 uppercase tracking-wider font-semibold">Uptime</div>
#                         <div id="stat-uptime" class="text-sm font-bold text-cyan-400 mt-0.5">0.0s</div>
#                     </div>
#                     <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3 hover:border-yellow-500/40 transition">
#                         <div class="text-[10px] text-zinc-500 uppercase tracking-wider font-semibold">Discovered</div>
#                         <div id="stat-wallets" class="text-sm font-bold text-yellow-400 mt-0.5">0</div>
#                     </div>
#                     <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3 hover:border-blue-500/40 transition">
#                         <div class="text-[10px] text-zinc-500 uppercase tracking-wider font-semibold">Queue Pending</div>
#                         <div id="stat-pending" class="text-sm font-bold text-blue-400 mt-0.5">0</div>
#                     </div>
#                     <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3 hover:border-emerald-500/40 transition">
#                         <div class="text-[10px] text-zinc-500 uppercase tracking-wider font-semibold">Stallions</div>
#                         <div id="stat-analyzed" class="text-sm font-bold text-emerald-400 mt-0.5">0</div>
#                     </div>
#                     <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3 hover:border-purple-500/40 transition">
#                         <div class="text-[10px] text-zinc-500 uppercase tracking-wider font-semibold">Evaluated</div>
#                         <div id="stat-evaluated" class="text-sm font-bold text-purple-400 mt-0.5">0</div>
#                     </div>
#                     <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3 hover:border-amber-500/40 transition">
#                         <div class="text-[10px] text-zinc-500 uppercase tracking-wider font-semibold">Fetched txt</div>
#                         <div id="stat-fetched" class="text-sm font-bold text-amber-400 mt-0.5">0</div>
#                     </div>
#                 </div>
#             </div>

#             <!-- COMPONENT STATUS -->
#             <div class="mt-4 pt-4 border-t border-zinc-800/80 flex flex-wrap items-center justify-between gap-3 text-xs font-mono">
#                 <div class="flex items-center space-x-2">
#                     <span class="text-zinc-400 font-bold uppercase">Component Freeze Radar:</span>
#                 </div>
#                 <div class="flex flex-wrap items-center gap-4">
#                     <div id="hb-web" class="px-2.5 py-1 rounded bg-emerald-500/10 text-emerald-400 border border-emerald-500/30 font-bold">
#                         🟢 Web Server: Active (<span id="hb-web-sec">0s</span>)
#                     </div>
#                     <div id="hb-file" class="px-2.5 py-1 rounded bg-emerald-500/10 text-emerald-400 border border-emerald-500/30 font-bold">
#                         🟢 File Monitor: Active (<span id="hb-file-sec">0s</span>)
#                     </div>
#                     <div id="hb-fetcher" class="px-2.5 py-1 rounded bg-emerald-500/10 text-emerald-400 border border-emerald-500/30 font-bold">
#                         🟢 Profile Fetcher: Active (<span id="hb-fetcher-sec">0s</span>)
#                     </div>
#                 </div>
#             </div>
#         </div>

#         <!-- TAB NAVIGATION -->
#         <div class="flex flex-wrap border-b border-zinc-800 font-mono text-xs gap-2">
#             <button id="tab-btn-leaderboard" onclick="switchTab('leaderboard')"
#                     class="px-5 py-3 font-bold border-b-2 border-emerald-400 text-emerald-400 bg-emerald-500/10 rounded-t-xl transition flex items-center gap-2">
#                 🏆 BTC Quant Stallions (Filtered Leaderboard)
#             </button>
#             <button id="tab-btn-archive" onclick="switchTab('archive')"
#                     class="px-5 py-3 font-bold border-b-2 border-transparent text-zinc-400 hover:text-zinc-200 rounded-t-xl transition flex items-center gap-2">
#                 📊 Full Evaluated Archive (Top to Bottom)
#             </button>
#             <button id="tab-btn-trades" onclick="switchTab('trades')"
#                     class="px-5 py-3 font-bold border-b-2 border-transparent text-zinc-400 hover:text-zinc-200 rounded-t-xl transition flex items-center gap-2">
#                 🔥 Live BTC 5M Fills Stream
#             </button>
#             <button id="tab-btn-logs" onclick="switchTab('logs')"
#                     class="px-5 py-3 font-bold border-b-2 border-transparent text-zinc-400 hover:text-zinc-200 rounded-t-xl transition flex items-center gap-2">
#                 🚨 Diagnostic Console
#             </button>
#         </div>

#         <!-- TAB 1: STALLIONS LEADERBOARD -->
#         <div id="tab-content-leaderboard" class="bg-cardbg/80 backdrop-blur-md border border-cardborder rounded-2xl p-6 space-y-4 glow-emerald">

#             <div class="flex flex-col md:flex-row md:items-center justify-between gap-4 bg-zinc-900/80 p-3.5 rounded-xl border border-zinc-800/80 font-mono text-xs">
#                 <div class="flex flex-wrap items-center gap-2">
#                     <button id="filter-btn-all" onclick="setLeaderboardFilter('all')"
#                             class="px-3 py-1.5 rounded-lg font-bold bg-emerald-500/20 text-emerald-300 border border-emerald-500/40 transition">
#                         All Stallions (<span id="cnt-all">0</span>)
#                     </button>
#                     <button id="filter-btn-unseen" onclick="setLeaderboardFilter('unseen')"
#                             class="px-3 py-1.5 rounded-lg font-bold bg-zinc-800 text-zinc-400 border border-zinc-700 hover:text-cyan-300 transition">
#                         ⚡ Unseen Only (<span id="cnt-unseen">0</span>)
#                     </button>
#                     <button id="filter-btn-favs" onclick="setLeaderboardFilter('favs')"
#                             class="px-3 py-1.5 rounded-lg font-bold bg-zinc-800 text-zinc-400 border border-zinc-700 hover:text-amber-300 transition">
#                         ⭐ Favorites (<span id="cnt-favs">0</span>)
#                     </button>
#                 </div>

#                 <div class="flex items-center gap-2">
#                     <input type="text" id="lb-search" oninput="handleSearch(this.value)"
#                            placeholder="🔍 Search pseudonym or 0x..."
#                            class="bg-black/80 text-zinc-200 border border-zinc-800 focus:border-cyan-500 rounded-lg px-3 py-1.5 text-xs font-mono outline-none w-full sm:w-64 transition">
#                 </div>
#             </div>

#             <div class="overflow-x-auto max-h-[750px] overflow-y-auto">
#                 <table class="w-full text-left border-collapse">
#                     <thead class="sticky top-0 bg-cardbg z-10 shadow-md">
#                         <tr class="border-b border-zinc-800 text-[11px] text-zinc-400 font-mono uppercase tracking-wider">
#                             <th class="py-3.5 px-3 text-center">⭐</th>
#                             <th class="py-3.5 px-3">Rank</th>
#                             <th class="py-3.5 px-4">Trader Pseudonym / Address</th>
#                             <th class="py-3.5 px-3 text-center">Status</th>
#                             <th class="py-3.5 px-4 text-right">7D Realized PnL ($)</th>
#                             <th class="py-3.5 px-4 text-right">All-Time Total PnL ($)</th>
#                             <th class="py-3.5 px-4 text-center">Profit Factor</th>
#                             <th class="py-3.5 px-4 text-center">Win Rate</th>
#                             <th class="py-3.5 px-4 text-right">Max DD ($)</th>
#                         </tr>
#                     </thead>
#                     <tbody id="leaderboard-body" class="divide-y divide-zinc-800/40 text-xs font-mono">
#                         <tr>
#                             <td colspan="9" class="py-12 text-center text-zinc-500 italic">
#                                 Scanning active BTC 5M markets for Stallions...
#                             </td>
#                         </tr>
#                     </tbody>
#                 </table>
#             </div>
#         </div>

#         <!-- TAB 2: FULL EVALUATED ARCHIVE -->
#         <div id="tab-content-archive" class="hidden bg-cardbg/80 backdrop-blur-md border border-cardborder rounded-2xl p-6 space-y-4 glow-purple">
#             <div class="flex items-center justify-between">
#                 <div class="flex items-center space-x-2">
#                     <span class="text-xl">📊</span>
#                     <h2 class="text-base font-extrabold text-zinc-100 tracking-wide uppercase">
#                         Full Evaluated Archive <span class="text-purple-400 text-xs font-mono ml-2">(Future.News API Evaluated)</span>
#                     </h2>
#                 </div>
#                 <span class="text-xs text-purple-400 font-mono bg-purple-500/10 px-3 py-1 rounded-lg border border-purple-500/20">Sorted by 7D PnL Descending</span>
#             </div>

#             <div class="overflow-x-auto max-h-[750px] overflow-y-auto">
#                 <table class="w-full text-left border-collapse">
#                     <thead class="sticky top-0 bg-cardbg z-10 shadow-md">
#                         <tr class="border-b border-zinc-800 text-[11px] text-zinc-400 font-mono uppercase tracking-wider">
#                             <th class="py-3.5 px-4">#</th>
#                             <th class="py-3.5 px-4">Trader / Address</th>
#                             <th class="py-3.5 px-4 text-center">Status</th>
#                             <th class="py-3.5 px-4">Evaluation Details / Reason</th>
#                             <th class="py-3.5 px-4 text-right">7D PnL ($)</th>
#                             <th class="py-3.5 px-4 text-right">All-Time PnL ($)</th>
#                             <th class="py-3.5 px-4 text-center">Profit Factor</th>
#                             <th class="py-3.5 px-4 text-center">Win Rate</th>
#                             <th class="py-3.5 px-4 text-center">Direct Links</th>
#                         </tr>
#                     </thead>
#                     <tbody id="archive-body" class="divide-y divide-zinc-800/40 text-xs font-mono">
#                         <tr>
#                             <td colspan="9" class="py-12 text-center text-zinc-500 italic">
#                                 Loading full archive of evaluated profiles...
#                             </td>
#                         </tr>
#                     </tbody>
#                 </table>
#             </div>
#         </div>

#         <!-- TAB 3: LIVE TRADES STREAM -->
#         <div id="tab-content-trades" class="hidden bg-cardbg/80 backdrop-blur-md border border-cardborder rounded-2xl p-6 space-y-4 glow-cyan">
#             <div class="flex items-center justify-between">
#                 <div class="flex items-center space-x-2">
#                     <span class="text-xl">🔥</span>
#                     <h2 class="text-base font-extrabold text-zinc-100 tracking-wide uppercase">
#                         Live BTC 5M Fills Stream <span class="text-cyan-400 text-xs font-mono ml-2">(Order Size ≥ $15 USD | Newest First)</span>
#                     </h2>
#                 </div>
#                 <span class="text-xs text-cyan-400/90 font-mono bg-cyan-500/10 px-3 py-1 rounded-lg border border-cyan-500/20">Real-Time Trades</span>
#             </div>

#             <div class="overflow-x-auto">
#                 <table class="w-full text-left border-collapse">
#                     <thead>
#                         <tr class="border-b border-zinc-800/80 text-[11px] text-zinc-400 font-mono uppercase tracking-wider">
#                             <th class="py-3.5 px-4">Fill Time</th>
#                             <th class="py-3.5 px-4">BTC 5M Target Window</th>
#                             <th class="py-3.5 px-4">Outcome</th>
#                             <th class="py-3.5 px-4">Side</th>
#                             <th class="py-3.5 px-4 text-right">Price</th>
#                             <th class="py-3.5 px-4 text-right">Size ($USD)</th>
#                             <th class="py-3.5 px-4">Trader Direct Links</th>
#                         </tr>
#                     </thead>
#                     <tbody id="trades-body" class="divide-y divide-zinc-800/40 text-xs font-mono">
#                         <tr>
#                             <td colspan="7" class="py-12 text-center text-zinc-500 italic">
#                                 Listening for live active BTC 5M trades...
#                             </td>
#                         </tr>
#                     </tbody>
#                 </table>
#             </div>
#         </div>

#         <!-- TAB 4: DIAGNOSTIC CONSOLE -->
#         <div id="tab-content-logs" class="hidden bg-cardbg/80 backdrop-blur-md border border-cardborder rounded-2xl p-6 space-y-3">
#             <div class="flex items-center justify-between">
#                 <h2 class="text-xs font-bold text-rose-400 tracking-wider uppercase flex items-center gap-2 font-mono">
#                     <span>🚨</span> System Diagnostic Console & Live Queue Logs
#                 </h2>
#                 <span class="text-[10px] text-zinc-500 font-mono">Traceback Monitor</span>
#             </div>
#             <div id="diagnostic-console" class="bg-black/95 border border-zinc-800/80 rounded-xl p-4 font-mono text-[11px] text-zinc-300 h-96 overflow-y-auto space-y-1.5 whitespace-pre-wrap select-text">
#                 <div class="text-zinc-500 italic">Diagnostic console initialized. Monitoring components...</div>
#             </div>
#         </div>

#     </div>

#     <!-- TRADER PROFILE MODAL -->
#     <div id="trader-modal" class="hidden fixed inset-0 bg-black/80 backdrop-blur-md z-50 flex items-center justify-center p-4 transition-all duration-300">
#         <div class="bg-cardbg border border-purple-500/30 w-full max-w-2xl rounded-2xl p-6 space-y-6 shadow-[0_0_50px_rgba(168,85,247,0.15)] relative">
#             <button onclick="closeModal()" class="absolute top-4 right-4 text-zinc-400 hover:text-white text-lg font-bold">✕</button>

#             <div class="space-y-1">
#                 <div class="flex items-center space-x-2">
#                     <button id="modal-btn-star" onclick="toggleModalFavorite()" class="text-xl hover:scale-125 transition">⭐</button>
#                     <h2 id="modal-title" class="text-xl font-extrabold text-purple-400 font-mono">Trader Profile</h2>
#                     <span id="modal-tags" class="flex gap-1"></span>
#                 </div>
#                 <div class="flex items-center space-x-2">
#                     <p id="modal-wallet" class="text-xs font-mono text-zinc-400 select-all"></p>
#                     <button id="btn-copy" onclick="copyWallet()" class="text-[10px] bg-zinc-800 hover:bg-zinc-700 text-zinc-300 px-2 py-0.5 rounded border border-zinc-700 font-mono">Copy</button>
#                 </div>
#             </div>

#             <div class="grid grid-cols-2 sm:grid-cols-4 gap-3 font-mono">
#                 <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5">
#                     <div class="text-[10px] text-zinc-500 uppercase font-semibold">7D Realized PnL</div>
#                     <div id="m-pnl7d" class="text-base font-bold text-emerald-400 mt-0.5"></div>
#                 </div>
#                 <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5">
#                     <div class="text-[10px] text-zinc-500 uppercase font-semibold">All-Time Total PnL</div>
#                     <div id="m-allpnl" class="text-base font-bold mt-0.5"></div>
#                 </div>
#                 <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5">
#                     <div class="text-[10px] text-zinc-500 uppercase font-semibold">Profit Factor</div>
#                     <div id="m-pf" class="text-base font-bold text-emerald-400 mt-0.5"></div>
#                 </div>
#                 <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5">
#                     <div class="text-[10px] text-zinc-500 uppercase font-semibold">Win Rate</div>
#                     <div id="m-wr" class="text-base font-bold text-cyan-400 mt-0.5"></div>
#                 </div>
#                 <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5 col-span-2">
#                     <div class="text-[10px] text-zinc-500 uppercase font-semibold">Max Drawdown</div>
#                     <div id="m-dd" class="text-base font-bold text-rose-400 mt-0.5"></div>
#                 </div>
#             </div>

#             <div class="flex flex-col sm:flex-row gap-3 pt-2">
#                 <a id="modal-btn-future" href="#" target="_blank" rel="noopener noreferrer"
#                    class="flex-1 text-center py-3 px-4 rounded-xl font-semibold text-xs bg-purple-600/20 text-purple-300 hover:bg-purple-600/40 border border-purple-500/30 transition shadow-lg">
#                    🔍 View Future.News History
#                 </a>
#                 <a id="modal-btn-poly" href="#" target="_blank" rel="noopener noreferrer"
#                    class="flex-1 text-center py-3 px-4 rounded-xl font-semibold text-xs bg-cyan-600/20 text-cyan-300 hover:bg-cyan-600/40 border border-cyan-500/30 transition shadow-lg">
#                    📈 View Polymarket Profile
#                 </a>
#             </div>
#         </div>
#     </div>

#     <!-- CLIENT SSE & STATE SCRIPT -->
#     <script>
#         let rawLeaderboard = [];
#         let rawArchive = [];
#         let leaderboardMap = {};
#         let archiveMap = {};

#         let seenWallets = new Set(JSON.parse(localStorage.getItem('pm_seen_wallets') || '[]'));
#         let favoriteWallets = new Set(JSON.parse(localStorage.getItem('pm_favorite_wallets') || '[]'));

#         let currentLbFilter = 'all';
#         let searchQuery = '';
#         let currentModalWallet = null;
#         let lastSseTime = Date.now();

#         function switchTab(tabId) {
#             ['leaderboard', 'archive', 'trades', 'logs'].forEach(t => {
#                 const btn = document.getElementById(`tab-btn-${t}`);
#                 const content = document.getElementById(`tab-content-${t}`);
#                 if (t === tabId) {
#                     btn.className = "px-5 py-3 font-bold border-b-2 border-emerald-400 text-emerald-400 bg-emerald-500/10 rounded-t-xl transition flex items-center gap-2";
#                     content.classList.remove('hidden');
#                 } else {
#                     btn.className = "px-5 py-3 font-bold border-b-2 border-transparent text-zinc-400 hover:text-zinc-200 rounded-t-xl transition flex items-center gap-2";
#                     content.classList.add('hidden');
#                 }
#             });
#         }

#         function setLeaderboardFilter(filterType) {
#             currentLbFilter = filterType;
#             ['all', 'unseen', 'favs'].forEach(f => {
#                 const btn = document.getElementById(`filter-btn-${f}`);
#                 if (f === filterType) {
#                     btn.className = "px-3 py-1.5 rounded-lg font-bold bg-emerald-500/20 text-emerald-300 border border-emerald-500/40 transition shadow-sm";
#                 } else {
#                     btn.className = "px-3 py-1.5 rounded-lg font-bold bg-zinc-800 text-zinc-400 border border-zinc-700 hover:text-zinc-200 transition";
#                 }
#             });
#             renderLeaderboard();
#         }

#         function handleSearch(val) {
#             searchQuery = (val || '').toLowerCase().trim();
#             renderLeaderboard();
#         }

#         function toggleFavorite(wallet, event) {
#             if (event) event.stopPropagation();
#             if (favoriteWallets.has(wallet)) {
#                 favoriteWallets.delete(wallet);
#             } else {
#                 favoriteWallets.add(wallet);
#             }
#             localStorage.setItem('pm_favorite_wallets', JSON.stringify(Array.from(favoriteWallets)));
#             fetch(`/api/sync_favorites`, {
#                 method: 'POST',
#                 headers: {'Content-Type': 'application/json'},
#                 body: JSON.stringify(Array.from(favoriteWallets))
#             }).catch(() => {});
#             updateCounts();
#             renderLeaderboard();
#             if (currentModalWallet === wallet) updateModalStar();
#         }

#         function markSeen(wallet) {
#             if (!seenWallets.has(wallet)) {
#                 seenWallets.add(wallet);
#                 localStorage.setItem('pm_seen_wallets', JSON.stringify(Array.from(seenWallets)));
#                 fetch(`/api/mark_seen?wallet=${encodeURIComponent(wallet)}`).catch(() => {});
#                 updateCounts();
#                 renderLeaderboard();
#             }
#         }

#         function updateCounts() {
#             document.getElementById('cnt-all').innerText = rawLeaderboard.length;
#             const unseenCount = rawLeaderboard.filter(p => !seenWallets.has(p.wallet_address)).length;
#             document.getElementById('cnt-unseen').innerText = unseenCount;
#             const favsCount = rawLeaderboard.filter(p => favoriteWallets.has(p.wallet_address)).length;
#             document.getElementById('cnt-favs').innerText = favsCount;
#         }

#         function updateCountdown() {
#             const nowSec = Math.floor(Date.now() / 1000);
#             const remaining = 300 - (nowSec % 300);
#             const mins = Math.floor(remaining / 60);
#             const secs = remaining % 60;
#             document.getElementById('window-timer').innerText = `${mins}m ${secs < 10 ? '0' : ''}${secs}s`;
#         }
#         setInterval(updateCountdown, 1000);

#         function openModal(wallet) {
#             currentModalWallet = wallet;
#             markSeen(wallet);

#             const p = leaderboardMap[wallet] || archiveMap[wallet];
#             if (!p) return;

#             document.getElementById('modal-title').innerText = p.pseudonym || 'Trader Profile';
#             document.getElementById('modal-wallet').innerText = p.wallet_address;
#             updateModalStar();

#             const pnl7dFormatted = (p.pnl_7d >= 0 ? '+$' : '-$') + Math.abs(p.pnl_7d || 0).toLocaleString('en-US', {minimumFractionDigits: 2});
#             document.getElementById('m-pnl7d').innerText = pnl7dFormatted;

#             const pnlClass = (p.all_time_pnl || 0) >= 0 ? 'text-emerald-400' : 'text-rose-400';
#             document.getElementById('m-allpnl').className = `text-base font-bold ${pnlClass}`;
#             document.getElementById('m-allpnl').innerText = ((p.all_time_pnl || 0) >= 0 ? '+$' : '-$') + Math.abs(p.all_time_pnl || 0).toLocaleString('en-US', {minimumFractionDigits: 2});

#             document.getElementById('m-pf').innerText = (p.profit_factor || 0).toFixed(2);
#             document.getElementById('m-wr').innerText = (p.win_rate_pct || 0).toFixed(1) + '%';
#             document.getElementById('m-dd').innerText = '$' + (p.max_drawdown_usd || 0).toFixed(2);

#             const tagsContainer = document.getElementById('modal-tags');
#             let tagsHtml = (p.tags || []).map(t => `<span class="px-2 py-0.5 text-[10px] rounded bg-purple-500/20 text-purple-300 border border-purple-500/30 font-mono">${t}</span>`).join('');
#             if (p.pnl_7d >= 10000) tagsHtml += `<span class="px-2 py-0.5 text-[10px] rounded bg-amber-500/20 text-amber-300 border border-amber-500/30 font-mono">⚡ STALLION</span>`;
#             tagsContainer.innerHTML = tagsHtml;

#             document.getElementById('modal-btn-future').href = `https://future.news/address/${p.wallet_address}?tab=history`;
#             document.getElementById('modal-btn-poly').href = `https://polymarket.com/profile/${p.wallet_address}`;

#             document.getElementById('trader-modal').classList.remove('hidden');
#         }

#         function updateModalStar() {
#             const btn = document.getElementById('modal-btn-star');
#             if (favoriteWallets.has(currentModalWallet)) {
#                 btn.innerText = '⭐';
#             } else {
#                 btn.innerText = '☆';
#             }
#         }

#         function toggleModalFavorite() {
#             if (currentModalWallet) toggleFavorite(currentModalWallet);
#         }

#         function closeModal() {
#             document.getElementById('trader-modal').classList.add('hidden');
#             currentModalWallet = null;
#         }

#         function copyWallet() {
#             const w = document.getElementById('modal-wallet').innerText;
#             navigator.clipboard.writeText(w);
#             const btn = document.getElementById('btn-copy');
#             btn.innerText = 'Copied!';
#             setTimeout(() => { btn.innerText = 'Copy'; }, 1500);
#         }

#         document.addEventListener('keydown', (e) => {
#             if (e.key === 'Escape') closeModal();
#         });

#         function renderLeaderboard() {
#             const lbBody = document.getElementById('leaderboard-body');

#             let filtered = rawLeaderboard.filter(p => {
#                 const w = p.wallet_address;
#                 if (currentLbFilter === 'unseen' && seenWallets.has(w)) return false;
#                 if (currentLbFilter === 'favs' && !favoriteWallets.has(w)) return false;

#                 if (searchQuery) {
#                     const pseudonym = (p.pseudonym || '').toLowerCase();
#                     if (!w.toLowerCase().includes(searchQuery) && !pseudonym.includes(searchQuery)) {
#                         return false;
#                     }
#                 }
#                 return true;
#             });

#             if (filtered.length === 0) {
#                 lbBody.innerHTML = `<tr><td colspan="9" class="py-12 text-center text-zinc-500 italic">No BTC Stallions match current filter criteria.</td></tr>`;
#                 return;
#             }

#             lbBody.innerHTML = filtered.map((p, idx) => {
#                 const w = p.wallet_address;
#                 const isFav = favoriteWallets.has(w);
#                 const isSeen = seenWallets.has(w);

#                 const starIcon = isFav ? '⭐' : '☆';
#                 const starColor = isFav ? 'text-amber-400' : 'text-zinc-600 hover:text-amber-300';

#                 const rankBadge = idx === 0 ? '👑 #1' : (idx === 1 ? '🥈 #2' : (idx === 2 ? '🥉 #3' : `#${idx + 1}`));
#                 const pnl7dFormatted = '+$' + Math.abs(p.pnl_7d).toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
#                 const pnlClass = p.all_time_pnl >= 0 ? 'text-emerald-400' : 'text-rose-400';
#                 const pnlFormatted = '+$' + Math.abs(p.all_time_pnl).toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
#                 const walletShort = w.substring(0, 8) + '...' + w.substring(w.length - 6);
#                 const displayName = p.pseudonym ? `${p.pseudonym}` : walletShort;

#                 const statusTag = isSeen
#                     ? `<span class="px-2 py-0.5 rounded bg-zinc-800/80 text-zinc-500 border border-zinc-700/60 font-bold text-[9px]">👁️ SEEN</span>`
#                     : `<span class="px-2 py-0.5 rounded bg-cyan-500/20 text-cyan-300 border border-cyan-500/40 font-bold text-[9px] pulse-slow">⚡ UNSEEN</span>`;

#                 const rowBg = isFav ? 'bg-amber-500/5 hover:bg-amber-500/10' : 'hover:bg-zinc-800/60';

#                 return `
#                     <tr class="${rowBg} transition cursor-pointer group" onclick="openModal('${w}')">
#                         <td class="py-3.5 px-3 text-center text-base ${starColor}" onclick="toggleFavorite('${w}', event)" title="Toggle Favorite">
#                             ${starIcon}
#                         </td>
#                         <td class="py-3.5 px-3 font-bold text-zinc-400 group-hover:text-purple-400">${rankBadge}</td>
#                         <td class="py-3.5 px-4">
#                             <div class="font-bold text-cyan-300 group-hover:text-cyan-200 group-hover:underline">${displayName}</div>
#                             <div class="text-[10px] text-zinc-500 font-mono">${walletShort}</div>
#                         </td>
#                         <td class="py-3.5 px-3 text-center">${statusTag}</td>
#                         <td class="py-3.5 px-4 text-right font-extrabold text-emerald-400">${pnl7dFormatted}</td>
#                         <td class="py-3.5 px-4 text-right font-bold ${pnlClass}">${pnlFormatted}</td>
#                         <td class="py-3.5 px-4 text-center text-emerald-400 font-bold">${p.profit_factor.toFixed(2)}</td>
#                         <td class="py-3.5 px-4 text-center">
#                             <span class="inline-block px-2.5 py-0.5 rounded-md bg-zinc-800/80 text-zinc-200 border border-zinc-700">
#                                 ${p.win_rate_pct.toFixed(1)}%
#                             </span>
#                         </td>
#                         <td class="py-3.5 px-4 text-right text-rose-400/90">$${p.max_drawdown_usd.toFixed(2)}</td>
#                     </tr>
#                 `;
#             }).join('');
#         }

#         function updateHeartbeatUI(hbs) {
#             const nowSec = Math.floor(Date.now() / 1000);
#             const components = [
#                 { id: 'web', key: 'web_server', label: 'Web Server' },
#                 { id: 'file', key: 'file_monitor', label: 'File Monitor' },
#                 { id: 'fetcher', key: 'fetcher', label: 'Profile Fetcher' }
#             ];

#             components.forEach(c => {
#                 const lastPing = hbs[c.key] || 0;
#                 const diff = lastPing > 0 ? Math.max(0, Math.floor(nowSec - lastPing)) : 999;
#                 const elBox = document.getElementById(`hb-${c.id}`);

#                 if (diff > 30) {
#                     elBox.className = "px-2.5 py-1 rounded bg-rose-500/20 text-rose-400 border border-rose-500/40 font-bold pulse-slow";
#                     elBox.innerHTML = `🔴 CRITICAL: ${c.label} FROZEN (${diff}s ago)`;
#                 } else {
#                     elBox.className = "px-2.5 py-1 rounded bg-emerald-500/10 text-emerald-400 border border-emerald-500/30 font-bold";
#                     elBox.innerHTML = `🟢 ${c.label}: Active (<span id="hb-${c.id}-sec">${diff}s ago</span>)`;
#                 }
#             });
#         }

#         function processPayload(data) {
#             document.getElementById('stat-uptime').innerText = data.stats.uptime + 's';
#             document.getElementById('stat-wallets').innerText = data.stats.discovered_wallets;
#             document.getElementById('stat-pending').innerText = data.stats.queue_pending;
#             document.getElementById('stat-analyzed').innerText = data.stats.analyzed_profiles;
#             document.getElementById('stat-evaluated').innerText = data.stats.total_evaluated || 0;
#             document.getElementById('stat-fetched').innerText = data.stats.fetched_wallets_count || 0;
#             document.getElementById('window-time').innerText = data.stats.current_window_time;

#             updateHeartbeatUI(data.heartbeats || {});

#             rawLeaderboard = data.leaderboard || [];
#             rawArchive = data.all_profiles || [];

#             leaderboardMap = {};
#             rawLeaderboard.forEach(p => { leaderboardMap[p.wallet_address] = p; });

#             archiveMap = {};
#             rawArchive.forEach(p => { archiveMap[p.wallet_address] = p; });

#             updateCounts();
#             renderLeaderboard();

#             const archiveBody = document.getElementById('archive-body');
#             if (!rawArchive || rawArchive.length === 0) {
#                 archiveBody.innerHTML = `<tr><td colspan="9" class="py-12 text-center text-zinc-500 italic">No evaluated profiles recorded yet. Monitoring discovered_wallets.txt...</td></tr>`;
#             } else {
#                 archiveBody.innerHTML = rawArchive.map((p, idx) => {
#                     const isAcc = p.status === 'ACCEPTED';
#                     const statusBadge = isAcc
#                         ? `<span class="px-2 py-0.5 rounded bg-emerald-500/20 text-emerald-400 border border-emerald-500/30 font-bold text-[10px]">ACCEPTED</span>`
#                         : `<span class="px-2 py-0.5 rounded bg-rose-500/20 text-rose-400 border border-rose-500/30 font-bold text-[10px]">REJECTED</span>`;

#                     const walletShort = p.wallet_address.substring(0, 8) + '...' + p.wallet_address.substring(p.wallet_address.length - 6);
#                     const displayName = p.pseudonym ? `${p.pseudonym}` : walletShort;

#                     const pnl7dSign = (p.pnl_7d || 0) >= 0 ? '+' : '-';
#                     const pnl7dFormatted = pnl7dSign + '$' + Math.abs(p.pnl_7d || 0).toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
#                     const pnl7dClass = (p.pnl_7d || 0) >= 0 ? 'text-emerald-400' : 'text-rose-400';

#                     const allPnlSign = (p.all_time_pnl || 0) >= 0 ? '+' : '-';
#                     const allPnlFormatted = allPnlSign + '$' + Math.abs(p.all_time_pnl || 0).toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
#                     const allPnlClass = (p.all_time_pnl || 0) >= 0 ? 'text-emerald-400' : 'text-rose-400';

#                     return `
#                         <tr class="hover:bg-zinc-800/40 transition border-b border-zinc-800/30">
#                             <td class="py-3 px-4 text-zinc-500 font-bold">${idx + 1}</td>
#                             <td class="py-3 px-4">
#                                 <div class="font-bold text-zinc-200 cursor-pointer hover:text-cyan-300 hover:underline" onclick="openModal('${p.wallet_address}')">${displayName}</div>
#                                 <div class="text-[10px] text-zinc-500 font-mono">${walletShort}</div>
#                             </td>
#                             <td class="py-3 px-4 text-center">${statusBadge}</td>
#                             <td class="py-3 px-4 text-zinc-400 text-[11px] max-w-xs truncate" title="${p.rejection_reason || 'Passed All Filters'}">
#                                 ${p.rejection_reason || 'Passed All Filters'}
#                             </td>
#                             <td class="py-3 px-4 text-right font-bold ${pnl7dClass}">${pnl7dFormatted}</td>
#                             <td class="py-3 px-4 text-right font-semibold ${allPnlClass}">${allPnlFormatted}</td>
#                             <td class="py-3 px-4 text-center text-zinc-300">${(p.profit_factor || 0).toFixed(2)}</td>
#                             <td class="py-3 px-4 text-center text-zinc-400">${(p.win_rate_pct || 0).toFixed(1)}%</td>
#                             <td class="py-3 px-4 text-center">
#                                 <div class="flex items-center justify-center space-x-1.5">
#                                     <a href="https://future.news/address/${p.wallet_address}?tab=history" target="_blank" rel="noopener noreferrer"
#                                        class="px-2 py-0.5 rounded bg-purple-500/20 text-purple-300 hover:bg-purple-500/40 text-[10px] transition">
#                                        Future.News
#                                     </a>
#                                     <a href="https://polymarket.com/profile/${p.wallet_address}" target="_blank" rel="noopener noreferrer"
#                                        class="px-2 py-0.5 rounded bg-cyan-500/20 text-cyan-300 hover:bg-cyan-500/40 text-[10px] transition">
#                                        Polymarket
#                                     </a>
#                                 </div>
#                             </td>
#                         </tr>
#                     `;
#                 }).join('');
#             }

#             const logBox = document.getElementById('diagnostic-console');
#             if (data.logs && data.logs.length > 0) {
#                 logBox.innerHTML = data.logs.map(l => {
#                     const isAccept = l.includes('ACCEPT');
#                     const isErr = l.includes('ERROR') || l.includes('TRACEBACK');
#                     const color = isAccept ? 'text-emerald-400 font-bold' : (isErr ? 'text-rose-400 font-semibold' : 'text-zinc-400');
#                     return `<div class="${color}">${l}</div>`;
#                 }).join('');
#             }
#         }

#         function initSSE() {
#             try {
#                 if (window.evtSource) {
#                     window.evtSource.close();
#                 }
#                 const evtSource = new EventSource("/api/stream");
#                 window.evtSource = evtSource;

#                 evtSource.onmessage = function(e) {
#                     lastSseTime = Date.now();
#                     try {
#                         const data = JSON.parse(e.data);
#                         processPayload(data);
#                     } catch (err) {
#                         console.error("SSE parse error", err);
#                     }
#                 };

#                 evtSource.onerror = function() {
#                     evtSource.close();
#                     setTimeout(initSSE, 1000);
#                 };
#             } catch (err) {
#                 setTimeout(initSSE, 2000);
#             }
#         }

#         setInterval(() => {
#             if (Date.now() - lastSseTime > 5000) {
#                 lastSseTime = Date.now();
#                 initSSE();
#             }
#         }, 2500);

#         async function fallbackPoll() {
#             try {
#                 const res = await fetch('/api/data');
#                 if (res.ok) {
#                     const data = await res.json();
#                     processPayload(data);
#                 }
#             } catch (e) {}
#         }

#         initSSE();
#         fallbackPoll();
#     </script>
# </body>
# </html>
# """

# # ===========================================================================
# # HTTP SERVER & REQUEST HANDLER
# # ===========================================================================
# class ThreadedHTTPServer(ThreadingMixIn, HTTPServer):
#     daemon_threads = True
#     allow_reuse_address = True

# class DashboardHTTPRequestHandler(BaseHTTPRequestHandler):
#     def log_message(self, format, *args):
#         return

#     def get_serialized_state_payload(self) -> str:
#         STATE.update_heartbeat("web_server")

#         with STATE.lock:
#             analytics = list(STATE.analyzed_db.values())
#             all_evals = list(STATE.all_evaluations_db.values())
#             seen_wallets = list(STATE.seen_wallets)
#             fetched_count = len(STATE.fetched_wallets)
#             live_trades = sorted(list(STATE.live_trades_feed), key=lambda x: x.get('ts', 0), reverse=True)[:50]
#             heartbeats = dict(STATE.heartbeats)
#             logs = list(STATE.system_logs)
#             q_size = STATE.queue.qsize() if STATE.queue is not None else 0

#         win_start_ts = get_ny_next_5m_expiry_ts()
#         win_end_ts = win_start_ts + 300

#         dt_start_loc = datetime.fromtimestamp(win_start_ts)
#         dt_end_loc = datetime.fromtimestamp(win_end_ts)
#         dt_start_utc = datetime.fromtimestamp(win_start_ts, tz=timezone.utc)
#         dt_end_utc = datetime.fromtimestamp(win_end_ts, tz=timezone.utc)

#         window_str = f"{dt_start_loc.strftime('%H:%M')}-{dt_end_loc.strftime('%H:%M')} Local ({dt_start_utc.strftime('%H:%M')}-{dt_end_utc.strftime('%H:%M')} UTC)"

#         payload = {
#             "stats": {
#                 "uptime": round(time.time() - START_TIME, 1),
#                 "discovered_wallets": len(seen_wallets),
#                 "fetched_wallets_count": fetched_count,
#                 "queue_pending": q_size,
#                 "analyzed_profiles": len(analytics),
#                 "total_evaluated": len(all_evals),
#                 "current_window_ts": win_start_ts,
#                 "current_window_time": window_str
#             },
#             "leaderboard": sorted(analytics, key=lambda x: (x.get('pnl_7d', 0), x.get('all_time_pnl', 0)), reverse=True),
#             "all_profiles": sorted(all_evals, key=lambda x: (x.get('pnl_7d', 0), x.get('all_time_pnl', 0)), reverse=True),
#             "trades": live_trades,
#             "heartbeats": heartbeats,
#             "logs": logs
#         }
#         return json.dumps(payload)

#     def do_GET(self):
#         try:
#             parsed = urllib.parse.urlparse(self.path)
#             path = parsed.path

#             if path == '/' or path == '/index.html':
#                 self.send_response(200)
#                 self.send_header('Content-Type', 'text/html; charset=utf-8')
#                 self.end_headers()
#                 self.wfile.write(HTML_TEMPLATE.encode('utf-8'))

#             elif path.startswith('/api/mark_seen'):
#                 query = urllib.parse.parse_qs(parsed.query)
#                 w = query.get('wallet', [''])[0]
#                 if w:
#                     STATE.mark_wallet_seen(w)
#                 self.send_response(200)
#                 self.send_header('Content-Type', 'application/json')
#                 self.send_header('Access-Control-Allow-Origin', '*')
#                 self.end_headers()
#                 self.wfile.write(b'{"status":"ok"}')

#             elif path == '/api/stream':
#                 self.send_response(200)
#                 self.send_header('Content-Type', 'text/event-stream')
#                 self.send_header('Cache-Control', 'no-cache, no-transform')
#                 self.send_header('Connection', 'keep-alive')
#                 self.send_header('X-Accel-Buffering', 'no')
#                 self.send_header('Access-Control-Allow-Origin', '*')
#                 self.end_headers()

#                 try:
#                     self.wfile.write(b"retry: 1000\n\n")
#                     self.wfile.flush()

#                     while True:
#                         payload_json = self.get_serialized_state_payload()
#                         msg = f"data: {payload_json}\n\n"
#                         self.wfile.write(msg.encode('utf-8'))
#                         self.wfile.flush()
#                         time.sleep(0.5)
#                 except (BrokenPipeError, ConnectionResetError, socket.error, Exception):
#                     pass

#             elif path == '/api/data':
#                 self.send_response(200)
#                 self.send_header('Content-Type', 'application/json')
#                 self.send_header('Access-Control-Allow-Origin', '*')
#                 self.end_headers()
#                 payload_json = self.get_serialized_state_payload()
#                 self.wfile.write(payload_json.encode('utf-8'))

#             else:
#                 self.send_response(404)
#                 self.end_headers()
#         except Exception:
#             pass

#     def do_POST(self):
#         try:
#             parsed = urllib.parse.urlparse(self.path)
#             path = parsed.path

#             if path == '/api/sync_favorites':
#                 content_length = int(self.headers.get('Content-Length', 0))
#                 body = self.rfile.read(content_length).decode('utf-8') if content_length > 0 else '[]'
#                 try:
#                     fav_list = json.loads(body)
#                     if isinstance(fav_list, list):
#                         with STATE.lock:
#                             STATE.favorite_wallets = set(w.lower() for w in fav_list if isinstance(w, str))
#                 except Exception:
#                     pass
#                 self.send_response(200)
#                 self.send_header('Content-Type', 'application/json')
#                 self.end_headers()
#                 self.wfile.write(b'{"status":"ok"}')
#             else:
#                 self.send_response(404)
#                 self.end_headers()
#         except Exception:
#             pass

# async def background_persister():
#     while True:
#         await asyncio.sleep(10.0)
#         try:
#             STATE.save_to_disk()
#         except Exception as e:
#             STATE.log("BackgroundPersister", f"Save error: {e}", is_error=True)

# def start_web_server():
#     server_address = ('0.0.0.0', PORT)
#     httpd = ThreadedHTTPServer(server_address, DashboardHTTPRequestHandler)
#     print(f"\n🚀 Polymarket BTC 5M Intelligence Dashboard running at: http://localhost:{PORT}")
#     httpd.serve_forever()

# async def main_engine():
#     STATE.queue = asyncio.Queue()
#     STATE.load_from_disk()

#     await verify_credentials_or_crash()

#     persister_task = asyncio.create_task(background_persister())
#     monitor_task = asyncio.create_task(file_monitor_task())
#     fetcher = FetcherEngine()
#     fetcher_task = asyncio.create_task(fetcher.run())

#     try:
#         await asyncio.gather(persister_task, monitor_task, fetcher_task)
#     except Exception as e:
#         STATE.log("MainEngine", f"Fatal loop error: {e}", is_error=True)

# if __name__ == '__main__':
#     try:
#         server_thread = threading.Thread(target=start_web_server, daemon=True)
#         server_thread.start()

#         time.sleep(0.5)
#         webbrowser.open(f"http://localhost:{PORT}")

#         asyncio.run(main_engine())
#     except KeyboardInterrupt:
#         print("\nSaving data and shutting down gracefully...")
#         STATE.save_to_disk()
#         sys.exit(0)
#     except Exception as fatal_e:
#         print(f"\nFATAL EXCEPTION: {fatal_e}", file=sys.stderr)
#         traceback.print_exc()
#         sys.exit(1)


#!/usr/bin/env python3
"""
FUTURE.NEWS BTC 5M QUANT STALLIONS EVALUATOR & LIGHTWEIGHT DASHBOARD (PORT 6236)
================================================================================
 - ZERO SELENIUM DEPENDENCIES. Pure REST API execution engine.
 - Continuously monitors 'discovered_wallets.txt' for new candidate addresses.
 - Evaluates candidates across M=4 Parallel Workers using REST API & Cookies.
 - Filters qualified "Stallions" (7D PnL >= $2,000, Profit Factor >= 1.09, All-Time PnL > $0).
 - High-Performance SSE Dashboard (/api/stream): Transmits ONLY Unseen & Starred Stallions,
   eliminating payload bloat and UI lag.
"""

import asyncio
import json
import os
import sys
import time
import socket
import urllib.request
import urllib.error
import urllib.parse
import traceback
import webbrowser
import threading
from datetime import datetime, timezone, timedelta
from http.server import HTTPServer, BaseHTTPRequestHandler
from socketserver import ThreadingMixIn
from collections import deque
from typing import Dict, List, Set, Any, Optional, Tuple

try:
    import zoneinfo
    NY_TZ = zoneinfo.ZoneInfo("America/New_York")
except Exception:
    NY_TZ = timezone(timedelta(hours=-4))

# ===========================================================================
# 1. AUTHENTICATION, HEADERS & BASE PARAMETERS
# ===========================================================================
AUTHORIZATION_BEARER = (
    "Bearer YOUR_FUTURE_NEWS_TOKEN_HERE"
    "eyJhdWQiOiJmdXR1cmUubmV3cy9hY2Nlc3MiLCJkYXRhIjp7InVzZXJfaWQiOiIyN2YzYjM3MC1hODk4LTRjNGUtYmFmOS01MWUyYmZkZDY0OTciLCJjbGllbnRfaWQiOiJmdXR1cmUfd2ViXzIwMjYwOTAyLTE0NzUtNmIwMTliZCIsImRldmljZV9pZCI6ImJjNDRiYWYzLTYwOGEtNGYzOS08NzdjLTFiYWY0YWQ5UTQxOSIsImZhdGhlcl9pZCI6IjVkMzc0ZGU3LTM2OGMtNGFkNC1iYzQxLWE0YzQ1NWE0YTg4OSIsImZpbmdlcnByaW50IjoidjE2YTg5YzRmMTJlMGU0NDRlZmY0MTFmNGFlNmI0ZWY2NyIsImFwcCI6ImZ1dHVyZSIsInBsYXRmb3JtIjoid2ViIn0sImV4cCI6MTc4ODUwNjEyMSwiaWF0IjoxNzg4NTA0MzIxLCJpc3OiOiJmdXR1cmUubmV3cy9zaWduZXIiLCJqdGkiOiI0NmY5ODcxOS04NWI4LTQxMzctYmNlOS1kODJkZTc0MDk1ZTkiLCJuYmYiOjE3ODg1MDQzMjEsInN1YiI6ImZ1dHVyZS5uZXdzL2FjY2VzcyIsInVzZXJfaWQiOiIyN2YzYjM3MC1hODk4LTRjNGUtYmFmOS01MWUyYmZkZDY0OTciLCJ2ZXIiOiIxLjAifQ."
    "mNFtNyx4xiGaiVg5dTpz3uIhbFWOhoLDtKmlhkPuvIlkmlcg318Rk9tRPPzkHzTuMHs5D1OXNe39cZ9i8kQKtg"
)

COOKIE_HEADER = (
    "g_state={\"i_l\":0,\"i_ll\":1788484208732,\"i_b\":\"wk5OTPgj7BoVuNwAd0ClXEq7mL7gPKrKCD/lhRyerYs\",\"i_e\":{\"enable_itp_optimization\":24},\"i_et\":1788484208732}; "
    "_did=5fe91862fcbb550a803a1285e00e31f4; "
    "_wt=AWqjVPlFKITiU0I6ahcLP8AlnBJ9FuLQHco8nwk; "
    "_csrf=n0dPbqGImaBOI1dhun68szyw1ltfEwRE; "
    "sid=future%7C9d8420b6af99c7499986585b1726c1fa; "
    "_ga_UGLVBMV4Z0=GS1.2.1788504321678711.c8b0262b9a7b532751492668dc3d263e.17LRYzoxTt3Jqs%2BObq2Isg%3D%3D.UQc5rUKUnyt63T9dky4jEw%3D%3D.wplYKqUtb9PXKEU9wFrGZA%3D%3D.RTzfgIXeTAd6KgvT7gE2qg%3D%3D; "
    "cf_clearance=YOUR_CF_CLEARANCE_COOKIE_HERE"
    "__cf_bm=tsF9vP8DqZxEU0bPQg1CZB8zeNdhHr0t42oADDLRD7o-1788505831.0206115-1.0.1.1-4HdY6j7xlr4aMaLVJHy9f2PXPxGACQcMRWb6rMaABBFM1GNenMND4IqFmSDNRzIP52hkY1FCZDrYFOANTLB8t9VILozM3K_ldCLETdM39z2z5n1bsHkkHS1miNqo00.I"
)

USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/152.0.0.0 Safari/537.36"

BASE_PARAMS = (
    "device_id=bc44baf3-608a-4f39-877c-1baf4ad99419"
    "&fp_did=unknown"
    "&client_id=future_web_20260902-1475-6b019bd"
    "&from_app=future-web"
    "&app_ver=20260902-1475-6b019bd"
    "&tz_name=America%2FToronto"
    "&tz_offset=-14400"
    "&app_lang=en-US"
    "&os=web"
    "&worker=0"
)

M_PROFILE_WORKERS = 4
PORT = 6236
MIN_7D_PNL_USD = 2000.0
API_TIMEOUT_SEC = 6.0

FILE_DISCOVERED_WALLETS = "discovered_wallets.txt"
FILE_ANALYTICS = "traders_analytics.json"
FILE_ALL_EVALUATIONS = "all_evaluations.json"
FILE_SEEN_WALLETS_JSON = "seen_wallets.json"
FILE_SEEN_WALLETS_TXT = "seen_wallets.txt"
FILE_FETCHED_WALLETS_TXT = "fetched_wallet.txt"
FILE_FAVORITE_WALLETS_JSON = "favorite_wallets.json"

FILE_LIVE_TRADES = "live_trades.json"
FILE_HEARTBEATS = "heartbeats.json"
FILE_LOGS = "system_logs.json"

START_TIME = time.time()
socket.setdefaulttimeout(6.0)

# ===========================================================================
# DISK READ / WRITE HELPERS
# ===========================================================================
def safe_read_json_sync(filepath: str, default: Any) -> Any:
    if not os.path.exists(filepath):
        return default
    try:
        with open(filepath, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return default

def safe_write_json_sync(filepath: str, data: Any):
    try:
        tmp_path = filepath + ".tmp"
        with open(tmp_path, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2)
        os.replace(tmp_path, filepath)
    except Exception as e:
        print(f"❌ Disk write error for {filepath}: {e}", file=sys.stderr)

def safe_read_lines_set(filepath: str) -> Set[str]:
    if not os.path.exists(filepath):
        return set()
    try:
        with open(filepath, 'r', encoding='utf-8') as f:
            return set(line.strip().lower() for line in f if line.strip())
    except Exception:
        return set()

def safe_append_line_sync(filepath: str, line: str):
    try:
        with open(filepath, 'a', encoding='utf-8') as f:
            f.write(line.strip().lower() + '\n')
    except Exception as e:
        print(f"❌ Text file append error for {filepath}: {e}", file=sys.stderr)

def safe_write_lines_sync(filepath: str, items: Set[str] | List[str]):
    try:
        tmp_path = filepath + ".tmp"
        with open(tmp_path, 'w', encoding='utf-8') as f:
            for item in sorted(list(items)):
                f.write(item.strip().lower() + '\n')
        os.replace(tmp_path, filepath)
    except Exception as e:
        print(f"❌ Text file write error for {filepath}: {e}", file=sys.stderr)

def get_ny_next_5m_expiry_ts() -> int:
    now_ts = int(time.time())
    return (now_ts // 300) * 300

# ===========================================================================
# GLOBAL SHARED STATE ENGINE
# ===========================================================================
class SharedState:
    def __init__(self):
        self.lock = threading.Lock()
        self.seen_wallets: Set[str] = set()
        self.fetched_wallets: Set[str] = set()
        self.favorite_wallets: Set[str] = set()
        self.analyzed_db: Dict[str, Dict[str, Any]] = {}
        self.all_evaluations_db: Dict[str, Dict[str, Any]] = {}
        self.live_trades_feed: List[Dict[str, Any]] = []
        self.queue: Optional[asyncio.Queue] = None
        self.system_logs = deque(maxlen=100)
        self.heartbeats: Dict[str, float] = {}

    def sync_fetched_wallets_from_disk(self):
        with self.lock:
            if not os.path.exists(FILE_FETCHED_WALLETS_TXT) and not os.path.exists("fetched_wallets.txt"):
                if len(self.fetched_wallets) > 0:
                    self.fetched_wallets.clear()
                    self.log("DiskSync", "🗑️ 'fetched_wallet.txt' missing on disk! Cache reset.")
            else:
                disk_fetched = safe_read_lines_set(FILE_FETCHED_WALLETS_TXT)
                disk_fetched.update(safe_read_lines_set("fetched_wallets.txt"))
                self.fetched_wallets = disk_fetched

    def mark_wallet_seen(self, wallet_address: str):
        w_clean = wallet_address.strip().lower()
        if not w_clean.startswith("0x") or len(w_clean) != 42:
            return
        with self.lock:
            self.seen_wallets.add(w_clean)
        safe_append_line_sync(FILE_SEEN_WALLETS_TXT, w_clean)

    def mark_wallet_fetched(self, wallet_address: str):
        w_clean = wallet_address.strip().lower()
        if not w_clean.startswith("0x") or len(w_clean) != 42:
            return
        with self.lock:
            self.fetched_wallets.add(w_clean)
        safe_append_line_sync(FILE_FETCHED_WALLETS_TXT, w_clean)

    def is_wallet_rejected_or_filtered(self, wallet_address: str) -> Tuple[bool, str]:
        w_clean = wallet_address.strip().lower()
        self.sync_fetched_wallets_from_disk()

        with self.lock:
            if w_clean in self.favorite_wallets:
                return True, "Already in Favorites"
            if w_clean in self.seen_wallets:
                return True, "Already in Seen Wallets"
            if w_clean in self.fetched_wallets:
                return True, "Already in Fetched Wallets"

        return False, ""

    def update_heartbeat(self, component_name: str):
        with self.lock:
            self.heartbeats[component_name] = round(time.time(), 2)

    def log(self, location: str, message: str, is_error: bool = False, is_accept: bool = False):
        t_str = time.strftime('%H:%M:%S')
        prefix = "❌ ERROR" if is_error else ("🔥 ACCEPT" if is_accept else "ℹ️ INFO")
        entry = f"[{t_str}] [{prefix}] [{location}] {message}"

        with self.lock:
            self.system_logs.appendleft(entry)

        if is_error:
            print(f"\033[91m{entry}\033[0m", file=sys.stderr)
        elif is_accept:
            print(f"\033[92m\033[1m{entry}\033[0m")
        else:
            print(f"\033[96m{entry}\033[0m")

    def load_from_disk(self):
        with self.lock:
            seen_json = safe_read_json_sync(FILE_SEEN_WALLETS_JSON, [])
            seen_txt = safe_read_lines_set(FILE_SEEN_WALLETS_TXT)
            self.seen_wallets = set(w.lower() for w in seen_json if isinstance(w, str)).union(seen_txt)

            self.fetched_wallets = safe_read_lines_set(FILE_FETCHED_WALLETS_TXT)
            if os.path.exists("fetched_wallets.txt"):
                self.fetched_wallets.update(safe_read_lines_set("fetched_wallets.txt"))

            fav_json = safe_read_json_sync(FILE_FAVORITE_WALLETS_JSON, [])
            self.favorite_wallets = set(w.lower() for w in fav_json if isinstance(w, str))

            analytics_list = safe_read_json_sync(FILE_ANALYTICS, [])
            self.analyzed_db = {x['wallet_address']: x for x in analytics_list if isinstance(x, dict) and 'wallet_address' in x}

            evals_list = safe_read_json_sync(FILE_ALL_EVALUATIONS, [])
            self.all_evaluations_db = {x['wallet_address']: x for x in evals_list if isinstance(x, dict) and 'wallet_address' in x}

            trades_list = safe_read_json_sync(FILE_LIVE_TRADES, [])
            self.live_trades_feed = [t for t in trades_list if isinstance(t, dict)]

            loaded_hbs = safe_read_json_sync(FILE_HEARTBEATS, {})
            self.heartbeats = loaded_hbs if isinstance(loaded_hbs, dict) else {}

            logs_list = safe_read_json_sync(FILE_LOGS, [])
            if isinstance(logs_list, list):
                self.system_logs = deque([l for l in logs_list if isinstance(l, str)], maxlen=100)

    def save_to_disk(self):
        with self.lock:
            seen_list = list(self.seen_wallets)
            fetched_list = list(self.fetched_wallets)
            fav_list = list(self.favorite_wallets)
            analytics_list = list(self.analyzed_db.values())
            evals_list = list(self.all_evaluations_db.values())
            trades_list = list(self.live_trades_feed)
            heartbeats_dict = dict(self.heartbeats)
            logs_list = list(self.system_logs)

        safe_write_json_sync(FILE_SEEN_WALLETS_JSON, seen_list)
        safe_write_lines_sync(FILE_SEEN_WALLETS_TXT, seen_list)
        safe_write_lines_sync(FILE_FETCHED_WALLETS_TXT, fetched_list)
        safe_write_json_sync(FILE_FAVORITE_WALLETS_JSON, fav_list)
        safe_write_json_sync(FILE_ANALYTICS, analytics_list)
        safe_write_json_sync(FILE_ALL_EVALUATIONS, evals_list)
        safe_write_json_sync(FILE_LIVE_TRADES, trades_list)
        safe_write_json_sync(FILE_HEARTBEATS, heartbeats_dict)
        safe_write_json_sync(FILE_LOGS, logs_list)

STATE = SharedState()

# ===========================================================================
# HTTP REST API ENGINE
# ===========================================================================
def get_exact_headers():
    return {
        "accept": "application/json, text/plain, */*",
        "accept-language": "en-US,en;q=0.9",
        "user-agent": USER_AGENT,
        "authorization": AUTHORIZATION_BEARER,
        "cookie": COOKIE_HEADER,
        "referer": "https://future.news/",
        "origin": "https://future.news",
    }

def fetch_future_news_api_sync(url: str, timeout: float = API_TIMEOUT_SEC, max_retries: int = 3) -> Optional[dict]:
    headers = get_exact_headers()
    for attempt in range(1, max_retries + 1):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if resp.status == 200:
                    raw_text = resp.read().decode('utf-8')
                    return json.loads(raw_text)
        except urllib.error.HTTPError as e:
            if e.code in [401, 403]:
                STATE.log("API_Fetch", f"❌ Auth HTTP Error {e.code} on {url[:65]}...", is_error=True)
                return None
        except Exception:
            pass

        if attempt < max_retries:
            time.sleep(0.3 * attempt)

    return None

async def fetch_future_news_api(url: str, timeout: float = API_TIMEOUT_SEC, max_retries: int = 3) -> Optional[dict]:
    return await asyncio.to_thread(fetch_future_news_api_sync, url, timeout, max_retries)

async def verify_credentials_or_crash():
    url = f"https://future.news/pf/api/v1/wallet/0x3048d65321be3497164cdfc2996f94f98a2e7537/profit_stat/7d?{BASE_PARAMS}"
    STATE.log("AuthCheck", "🧪 Verifying Future.News Auth Bearer token & Cloudflare cookies...")

    res = await fetch_future_news_api(url, timeout=6.0, max_retries=2)

    if not res or not isinstance(res, dict) or res.get('code') != 0:
        err_msg = (
            "\n"
            "========================================================================================\n"
            "❌ CRITICAL ERROR: FUTURE.NEWS AUTH TOKEN OR CLOUDFLARE COOKIES ARE EXPIRED/INVALID!\n"
            "👉 PLEASE COPY NEW 'AUTHORIZATION_BEARER' AND 'COOKIE_HEADER' AT THE TOP OF THIS SCRIPT!\n"
            "========================================================================================\n"
        )
        print(f"\033[91m\033[1m{err_msg}\033[0m", file=sys.stderr)
        STATE.log("AuthCheck", "❌ FATAL: Auth token or cookies expired!", is_error=True)
        sys.exit(1)

    STATE.log("AuthCheck", "✅ Future.News Auth Bearer token & Cloudflare cookies VERIFIED WORKING!", is_accept=True)

# ===========================================================================
# DISCOVERED WALLETS FILE MONITOR
# ===========================================================================
async def file_monitor_task():
    """Continuously monitors discovered_wallets.txt and enqueues new addresses."""
    STATE.log("FileMonitor", f"Monitoring '{FILE_DISCOVERED_WALLETS}' for newly discovered wallets...")
    processed_in_session = set()

    while True:
        try:
            STATE.update_heartbeat("file_monitor")
            if os.path.exists(FILE_DISCOVERED_WALLETS):
                candidates = safe_read_lines_set(FILE_DISCOVERED_WALLETS)
                new_candidates = []

                for w in candidates:
                    if w not in processed_in_session:
                        processed_in_session.add(w)
                        should_skip, _ = STATE.is_wallet_rejected_or_filtered(w)
                        if not should_skip:
                            new_candidates.append(w)

                if new_candidates:
                    for w in new_candidates:
                        if STATE.queue is not None:
                            STATE.queue.put_nowait(w)
                    STATE.log("FileMonitor", f"⚡ [ENQUEUED] Found {len(new_candidates)} NEW candidate wallets from file! (Pending: {STATE.queue.qsize()})")

        except Exception as e:
            STATE.log("FileMonitor", f"File monitor exception: {e}", is_error=True)

        await asyncio.sleep(0.5)

# ===========================================================================
# PROFILE EVALUATOR WORKERS (M=4)
# ===========================================================================
class DirectProfileFetcher:
    async def evaluate_wallet_stat(self, wallet_address: str, worker_id: int) -> Optional[Dict[str, Any]]:
        wallet_url = f"https://future.news/pf/api/v1/wallet/{wallet_address}/profit_stat/7d?{BASE_PARAMS}"

        def _record_eval(status: str, reason: str, total_profit=0.0, pnl_7d=0.0, profit_factor=0.0, win_rate=0.0, max_dd=0.0, pseudonym=""):
            eval_record = {
                "wallet_address": wallet_address,
                "pseudonym": pseudonym or wallet_address[:8],
                "status": status,
                "rejection_reason": reason,
                "all_time_pnl": round(total_profit, 2),
                "pnl_7d": round(pnl_7d, 2),
                "profit_factor": round(profit_factor, 2),
                "win_rate_pct": round(win_rate, 1),
                "max_drawdown_usd": round(max_dd, 2),
                "evaluated_at": int(time.time())
            }
            with STATE.lock:
                STATE.all_evaluations_db[wallet_address] = eval_record

        res = await fetch_future_news_api(wallet_url, timeout=API_TIMEOUT_SEC, max_retries=3)

        if not res:
            STATE.log("ProfileFetcher", f"⚠️ Transient network error for {wallet_address[:8]}. Re-queueing...", is_error=True)
            return None

        STATE.mark_wallet_fetched(wallet_address)

        if not isinstance(res, dict) or res.get('code') != 0:
            _record_eval("REJECTED", "Non-zero status code or invalid response")
            return {"status": "REJECTED"}

        stat_data = res.get('data', {})
        total_profit = float(stat_data.get('total_profit', 0) or 0.0)
        pnl_7d = float(stat_data.get('realized_profit_period', 0) or 0.0)
        profit_factor = float(stat_data.get('profit_factor', 0) or 0.0)
        win_rate_raw = float(stat_data.get('win_rate', 0) or 0.0)
        win_rate = win_rate_raw * 100.0 if win_rate_raw <= 1.0 else win_rate_raw
        max_dd = float(stat_data.get('max_drawdown', 0) or 0.0)
        pseudonym = stat_data.get('pseudonym') or stat_data.get('name') or wallet_address[:8]
        tags = stat_data.get('tags', [])

        STATE.log("ProfileFetcher", f"🎯 [STAT RECEIVED] {wallet_address[:8]} ({pseudonym}): Total PnL=${total_profit:,.2f}, 7D PnL=${pnl_7d:,.2f}, PF={profit_factor:.2f}")

        if total_profit <= 0.0:
            reason = f"All-Time Total PnL (${total_profit:,.2f}) <= $0"
            _record_eval("REJECTED", reason, total_profit, pnl_7d, profit_factor, win_rate, max_dd, pseudonym)
            return {"status": "REJECTED"}

        if profit_factor < 1.09:
            reason = f"Profit Factor ({profit_factor:.2f}) < 1.09"
            _record_eval("REJECTED", reason, total_profit, pnl_7d, profit_factor, win_rate, max_dd, pseudonym)
            return {"status": "REJECTED"}

        if pnl_7d < MIN_7D_PNL_USD:
            reason = f"7D Realized PnL (${pnl_7d:,.2f}) < ${MIN_7D_PNL_USD:,.2f}"
            _record_eval("REJECTED", reason, total_profit, pnl_7d, profit_factor, win_rate, max_dd, pseudonym)
            return {"status": "REJECTED"}

        profile = {
            "wallet_address": wallet_address,
            "pseudonym": pseudonym,
            "all_time_pnl": round(total_profit, 2),
            "pnl_7d": round(pnl_7d, 2),
            "profit_factor": round(profit_factor, 2),
            "win_rate_pct": round(win_rate, 1),
            "max_drawdown_usd": round(max_dd, 2),
            "tags": tags,
            "analyzed_at": int(time.time()),
            "status": "ACCEPTED"
        }

        _record_eval("ACCEPTED", "Passed All Criteria", total_profit, pnl_7d, profit_factor, win_rate, max_dd, pseudonym)
        STATE.log("FilterCheck", f"ACCEPTED STALLION {pseudonym} ({wallet_address[:8]}): 7D PnL=${pnl_7d:,.2f}, Total PnL=${total_profit:,.2f}, PF={profit_factor:.2f}", is_accept=True)
        return profile

class FetcherEngine:
    def __init__(self):
        self.evaluator = DirectProfileFetcher()

    async def heartbeat_loop(self):
        while True:
            STATE.update_heartbeat("fetcher")
            await asyncio.sleep(2.0)

    async def worker_task(self, worker_id: int):
        STATE.log("WorkerPool", f"Worker #{worker_id} started.")
        while True:
            if STATE.queue is None:
                await asyncio.sleep(0.1)
                continue

            wallet_address = await STATE.queue.get()

            try:
                q_rem = STATE.queue.qsize()
                STATE.log("WorkerPool", f"⏳ Worker #{worker_id} evaluating {wallet_address[:10]}... (Queue Remaining: {q_rem})")
                profile = await self.evaluator.evaluate_wallet_stat(wallet_address, worker_id)
                if profile and profile.get('status') == "ACCEPTED":
                    with STATE.lock:
                        STATE.analyzed_db[wallet_address] = profile
                elif profile is None:
                    await asyncio.sleep(1.0)
                    if STATE.queue is not None:
                        STATE.queue.put_nowait(wallet_address)

            except Exception as e:
                STATE.log("WorkerPool", f"Worker #{worker_id} error on {wallet_address[:10]}: {e}", is_error=True)
            finally:
                STATE.queue.task_done()
                await asyncio.sleep(0.1)

    async def run(self):
        STATE.log("FetcherEngine", f"Direct Profile Fetcher Engine Started ({M_PROFILE_WORKERS} Parallel Workers).")
        hb_task = asyncio.create_task(self.heartbeat_loop())
        workers = [asyncio.create_task(self.worker_task(i)) for i in range(M_PROFILE_WORKERS)]
        await asyncio.gather(hb_task, *workers)

# ===========================================================================
# STREAMLINED HIGH-PERFORMANCE DASHBOARD TEMPLATE
# ===========================================================================
HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="en" class="dark">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Future.News BTC 5M Quant Stallions Radar</title>
    <script src="https://cdn.tailwindcss.com"></script>
    <script>
        tailwind.config = {
            darkMode: 'class',
            theme: {
                extend: {
                    colors: {
                        darkbg: '#050508',
                        cardbg: '#0b0c10',
                        cardborder: '#1b1d24'
                    }
                }
            }
        }
    </script>
    <link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;600;700&family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet">
    <style>
        body { font-family: 'Inter', sans-serif; background-color: #050508; }
        .font-mono { font-family: 'JetBrains Mono', monospace; }
        .glow-emerald { box-shadow: 0 0 20px rgba(16, 185, 129, 0.15); }
        .glow-purple { box-shadow: 0 0 20px rgba(168, 85, 247, 0.15); }

        @keyframes pulseGlow {
            0%, 100% { opacity: 0.8; transform: scale(1); }
            50% { opacity: 1; transform: scale(1.05); }
        }
        .pulse-slow { animation: pulseGlow 3s infinite; }
    </style>
</head>
<body class="bg-darkbg text-zinc-100 min-h-screen p-4 md:p-6 selection:bg-purple-500 selection:text-white">
    <div class="max-w-7xl mx-auto space-y-6">

        <!-- HEADER & BRANDING -->
        <div class="relative overflow-hidden bg-cardbg/80 backdrop-blur-md border border-cardborder rounded-2xl p-6 glow-purple transition-all duration-300">
            <div class="absolute -right-12 -top-12 w-60 h-60 bg-amber-500/10 rounded-full blur-3xl pointer-events-none"></div>
            <div class="absolute -left-12 -bottom-12 w-60 h-60 bg-emerald-500/10 rounded-full blur-3xl pointer-events-none"></div>

            <div class="flex flex-col md:flex-row md:items-center justify-between gap-6 relative z-10">
                <div>
                    <div class="flex items-center space-x-3">
                        <h1 class="text-2xl md:text-3xl font-extrabold bg-gradient-to-r from-amber-400 via-cyan-400 to-purple-500 bg-clip-text text-transparent tracking-tight">
                            POLYMARKET BTC 5M QUANT STALLIONS
                        </h1>
                        <span class="inline-flex items-center px-3 py-1 rounded-full text-xs font-bold bg-amber-500/10 text-amber-400 border border-amber-500/30 glow-emerald">
                            <span class="w-2 h-2 rounded-full bg-amber-400 mr-2 pulse-slow"></span>
                            STREAMING LIVE
                        </span>
                    </div>
                    <div class="flex items-center gap-3 text-xs text-zinc-400 mt-2 font-mono">
                        <span class="text-purple-300 bg-purple-500/10 px-2 py-0.5 rounded border border-purple-500/20">
                            Market Window: <strong id="window-time" class="text-white">--:--:--</strong>
                        </span>
                        <span class="text-amber-300 bg-amber-500/10 px-2 py-0.5 rounded border border-amber-500/20">
                            Expiry Countdown: <strong id="window-timer" class="text-amber-400">0m 00s</strong>
                        </span>
                    </div>
                </div>

                <!-- SYSTEM METRICS -->
                <div class="grid grid-cols-2 sm:grid-cols-6 gap-3 font-mono text-center">
                    <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3 hover:border-cyan-500/40 transition">
                        <div class="text-[10px] text-zinc-500 uppercase font-semibold">Uptime</div>
                        <div id="stat-uptime" class="text-sm font-bold text-cyan-400 mt-0.5">0.0s</div>
                    </div>
                    <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3 hover:border-yellow-500/40 transition">
                        <div class="text-[10px] text-zinc-500 uppercase font-semibold">Discovered</div>
                        <div id="stat-wallets" class="text-sm font-bold text-yellow-400 mt-0.5">0</div>
                    </div>
                    <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3 hover:border-blue-500/40 transition">
                        <div class="text-[10px] text-zinc-500 uppercase font-semibold">Pending Queue</div>
                        <div id="stat-pending" class="text-sm font-bold text-blue-400 mt-0.5">0</div>
                    </div>
                    <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3 hover:border-emerald-500/40 transition">
                        <div class="text-[10px] text-zinc-500 uppercase font-semibold">⚡ Unseen</div>
                        <div id="stat-unseen" class="text-sm font-bold text-emerald-400 mt-0.5">0</div>
                    </div>
                    <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3 hover:border-amber-500/40 transition">
                        <div class="text-[10px] text-zinc-500 uppercase font-semibold">⭐ Starred</div>
                        <div id="stat-starred" class="text-sm font-bold text-amber-400 mt-0.5">0</div>
                    </div>
                    <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3 hover:border-purple-500/40 transition">
                        <div class="text-[10px] text-zinc-500 uppercase font-semibold">Evaluated</div>
                        <div id="stat-evaluated" class="text-sm font-bold text-purple-400 mt-0.5">0</div>
                    </div>
                </div>
            </div>

            <!-- COMPONENT STATUS -->
            <div class="mt-4 pt-4 border-t border-zinc-800/80 flex flex-wrap items-center justify-between gap-3 text-xs font-mono">
                <div class="flex items-center space-x-2">
                    <span class="text-zinc-400 font-bold uppercase">Component Freeze Radar:</span>
                </div>
                <div class="flex flex-wrap items-center gap-4">
                    <div id="hb-web" class="px-2.5 py-1 rounded bg-emerald-500/10 text-emerald-400 border border-emerald-500/30 font-bold">
                        🟢 Web Server: Active (<span id="hb-web-sec">0s</span>)
                    </div>
                    <div id="hb-file" class="px-2.5 py-1 rounded bg-emerald-500/10 text-emerald-400 border border-emerald-500/30 font-bold">
                        🟢 File Monitor: Active (<span id="hb-file-sec">0s</span>)
                    </div>
                    <div id="hb-fetcher" class="px-2.5 py-1 rounded bg-emerald-500/10 text-emerald-400 border border-emerald-500/30 font-bold">
                        🟢 Profile Fetcher: Active (<span id="hb-fetcher-sec">0s</span>)
                    </div>
                </div>
            </div>
        </div>

        <!-- TAB NAVIGATION -->
        <div class="flex flex-wrap border-b border-zinc-800 font-mono text-xs gap-2">
            <button id="tab-btn-stallions" onclick="switchTab('stallions')"
                    class="px-5 py-3 font-bold border-b-2 border-emerald-400 text-emerald-400 bg-emerald-500/10 rounded-t-xl transition flex items-center gap-2">
                ⚡ Unseen & ⭐ Starred Stallions
            </button>
            <button id="tab-btn-trades" onclick="switchTab('trades')"
                    class="px-5 py-3 font-bold border-b-2 border-transparent text-zinc-400 hover:text-zinc-200 rounded-t-xl transition flex items-center gap-2">
                🔥 Live BTC 5M Fills
            </button>
            <button id="tab-btn-logs" onclick="switchTab('logs')"
                    class="px-5 py-3 font-bold border-b-2 border-transparent text-zinc-400 hover:text-zinc-200 rounded-t-xl transition flex items-center gap-2">
                🚨 Diagnostic Console
            </button>
        </div>

        <!-- TAB 1: UNSEEN & STARRED STALLIONS -->
        <div id="tab-content-stallions" class="bg-cardbg/80 backdrop-blur-md border border-cardborder rounded-2xl p-6 space-y-4 glow-emerald">

            <div class="flex flex-col md:flex-row md:items-center justify-between gap-4 bg-zinc-900/80 p-3.5 rounded-xl border border-zinc-800/80 font-mono text-xs">
                <div class="flex flex-wrap items-center gap-2">
                    <button id="filter-btn-all" onclick="setStallionFilter('all')"
                            class="px-3 py-1.5 rounded-lg font-bold bg-emerald-500/20 text-emerald-300 border border-emerald-500/40 transition">
                        All Active (<span id="cnt-all">0</span>)
                    </button>
                    <button id="filter-btn-unseen" onclick="setStallionFilter('unseen')"
                            class="px-3 py-1.5 rounded-lg font-bold bg-zinc-800 text-zinc-400 border border-zinc-700 hover:text-cyan-300 transition">
                        ⚡ Unseen Only (<span id="cnt-unseen">0</span>)
                    </button>
                    <button id="filter-btn-favs" onclick="setStallionFilter('favs')"
                            class="px-3 py-1.5 rounded-lg font-bold bg-zinc-800 text-zinc-400 border border-zinc-700 hover:text-amber-300 transition">
                        ⭐ Starred Only (<span id="cnt-favs">0</span>)
                    </button>
                </div>

                <div class="flex items-center gap-2">
                    <input type="text" id="lb-search" oninput="handleSearch(this.value)"
                           placeholder="🔍 Search pseudonym or 0x..."
                           class="bg-black/80 text-zinc-200 border border-zinc-800 focus:border-cyan-500 rounded-lg px-3 py-1.5 text-xs font-mono outline-none w-full sm:w-64 transition">
                </div>
            </div>

            <div class="overflow-x-auto max-h-[750px] overflow-y-auto">
                <table class="w-full text-left border-collapse">
                    <thead class="sticky top-0 bg-cardbg z-10 shadow-md">
                        <tr class="border-b border-zinc-800 text-[11px] text-zinc-400 font-mono uppercase tracking-wider">
                            <th class="py-3.5 px-3 text-center">⭐</th>
                            <th class="py-3.5 px-3">Rank</th>
                            <th class="py-3.5 px-4">Trader Pseudonym / Address</th>
                            <th class="py-3.5 px-3 text-center">Status</th>
                            <th class="py-3.5 px-4 text-right">7D Realized PnL ($)</th>
                            <th class="py-3.5 px-4 text-right">All-Time Total PnL ($)</th>
                            <th class="py-3.5 px-4 text-center">Profit Factor</th>
                            <th class="py-3.5 px-4 text-center">Win Rate</th>
                            <th class="py-3.5 px-4 text-right">Max DD ($)</th>
                            <th class="py-3.5 px-4 text-center">Direct Links</th>
                        </tr>
                    </thead>
                    <tbody id="stallions-body" class="divide-y divide-zinc-800/40 text-xs font-mono">
                        <tr>
                            <td colspan="10" class="py-12 text-center text-zinc-500 italic">
                                Listening for new Stallions...
                            </td>
                        </tr>
                    </tbody>
                </table>
            </div>
        </div>

        <!-- TAB 2: LIVE TRADES STREAM -->
        <div id="tab-content-trades" class="hidden bg-cardbg/80 backdrop-blur-md border border-cardborder rounded-2xl p-6 space-y-4">
            <div class="flex items-center justify-between">
                <div class="flex items-center space-x-2">
                    <span class="text-xl">🔥</span>
                    <h2 class="text-base font-extrabold text-zinc-100 tracking-wide uppercase">
                        Live BTC 5M Fills Stream <span class="text-cyan-400 text-xs font-mono ml-2">(Order Size ≥ $15 USD)</span>
                    </h2>
                </div>
            </div>

            <div class="overflow-x-auto">
                <table class="w-full text-left border-collapse">
                    <thead>
                        <tr class="border-b border-zinc-800/80 text-[11px] text-zinc-400 font-mono uppercase tracking-wider">
                            <th class="py-3.5 px-4">Fill Time</th>
                            <th class="py-3.5 px-4">BTC 5M Target Window</th>
                            <th class="py-3.5 px-4">Outcome</th>
                            <th class="py-3.5 px-4">Side</th>
                            <th class="py-3.5 px-4 text-right">Price</th>
                            <th class="py-3.5 px-4 text-right">Size ($USD)</th>
                            <th class="py-3.5 px-4">Trader Links</th>
                        </tr>
                    </thead>
                    <tbody id="trades-body" class="divide-y divide-zinc-800/40 text-xs font-mono">
                        <tr>
                            <td colspan="7" class="py-12 text-center text-zinc-500 italic">
                                Listening for live active BTC 5M trades...
                            </td>
                        </tr>
                    </tbody>
                </table>
            </div>
        </div>

        <!-- TAB 3: DIAGNOSTIC CONSOLE -->
        <div id="tab-content-logs" class="hidden bg-cardbg/80 backdrop-blur-md border border-cardborder rounded-2xl p-6 space-y-3">
            <div class="flex items-center justify-between">
                <h2 class="text-xs font-bold text-rose-400 tracking-wider uppercase flex items-center gap-2 font-mono">
                    <span>🚨</span> System Diagnostic Console & Live Queue Logs
                </h2>
            </div>
            <div id="diagnostic-console" class="bg-black/95 border border-zinc-800/80 rounded-xl p-4 font-mono text-[11px] text-zinc-300 h-96 overflow-y-auto space-y-1.5 whitespace-pre-wrap select-text">
                <div class="text-zinc-500 italic">Console ready...</div>
            </div>
        </div>

    </div>

    <!-- TRADER PROFILE MODAL -->
    <div id="trader-modal" class="hidden fixed inset-0 bg-black/80 backdrop-blur-md z-50 flex items-center justify-center p-4 transition-all duration-300">
        <div class="bg-cardbg border border-purple-500/30 w-full max-w-2xl rounded-2xl p-6 space-y-6 shadow-[0_0_50px_rgba(168,85,247,0.15)] relative">
            <button onclick="closeModal()" class="absolute top-4 right-4 text-zinc-400 hover:text-white text-lg font-bold">✕</button>

            <div class="space-y-1">
                <div class="flex items-center space-x-2">
                    <button id="modal-btn-star" onclick="toggleModalFavorite()" class="text-xl hover:scale-125 transition">⭐</button>
                    <h2 id="modal-title" class="text-xl font-extrabold text-purple-400 font-mono">Trader Profile</h2>
                    <span id="modal-tags" class="flex gap-1"></span>
                </div>
                <div class="flex items-center space-x-2">
                    <p id="modal-wallet" class="text-xs font-mono text-zinc-400 select-all"></p>
                    <button id="btn-copy" onclick="copyWallet()" class="text-[10px] bg-zinc-800 hover:bg-zinc-700 text-zinc-300 px-2 py-0.5 rounded border border-zinc-700 font-mono">Copy</button>
                </div>
            </div>

            <div class="grid grid-cols-2 sm:grid-cols-4 gap-3 font-mono">
                <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5">
                    <div class="text-[10px] text-zinc-500 uppercase font-semibold">7D Realized PnL</div>
                    <div id="m-pnl7d" class="text-base font-bold text-emerald-400 mt-0.5"></div>
                </div>
                <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5">
                    <div class="text-[10px] text-zinc-500 uppercase font-semibold">All-Time Total PnL</div>
                    <div id="m-allpnl" class="text-base font-bold mt-0.5"></div>
                </div>
                <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5">
                    <div class="text-[10px] text-zinc-500 uppercase font-semibold">Profit Factor</div>
                    <div id="m-pf" class="text-base font-bold text-emerald-400 mt-0.5"></div>
                </div>
                <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5">
                    <div class="text-[10px] text-zinc-500 uppercase font-semibold">Win Rate</div>
                    <div id="m-wr" class="text-base font-bold text-cyan-400 mt-0.5"></div>
                </div>
                <div class="bg-zinc-900/90 border border-zinc-800 rounded-xl p-3.5 col-span-2">
                    <div class="text-[10px] text-zinc-500 uppercase font-semibold">Max Drawdown</div>
                    <div id="m-dd" class="text-base font-bold text-rose-400 mt-0.5"></div>
                </div>
            </div>

            <div class="flex flex-col sm:flex-row gap-3 pt-2">
                <a id="modal-btn-future" href="#" target="_blank" rel="noopener noreferrer"
                   class="flex-1 text-center py-3 px-4 rounded-xl font-semibold text-xs bg-purple-600/20 text-purple-300 hover:bg-purple-600/40 border border-purple-500/30 transition shadow-lg">
                   🔍 View Future.News History
                </a>
                <a id="modal-btn-poly" href="#" target="_blank" rel="noopener noreferrer"
                   class="flex-1 text-center py-3 px-4 rounded-xl font-semibold text-xs bg-cyan-600/20 text-cyan-300 hover:bg-cyan-600/40 border border-cyan-500/30 transition shadow-lg">
                   📈 View Polymarket Profile
                </a>
            </div>
        </div>
    </div>

    <!-- CLIENT SSE & STATE SCRIPT -->
    <script>
        let rawStallions = [];
        let stallionsMap = {};

        let seenWallets = new Set(JSON.parse(localStorage.getItem('pm_seen_wallets') || '[]'));
        let favoriteWallets = new Set(JSON.parse(localStorage.getItem('pm_favorite_wallets') || '[]'));

        let currentFilter = 'all';
        let searchQuery = '';
        let currentModalWallet = null;
        let lastSseTime = Date.now();

        function switchTab(tabId) {
            ['stallions', 'trades', 'logs'].forEach(t => {
                const btn = document.getElementById(`tab-btn-${t}`);
                const content = document.getElementById(`tab-content-${t}`);
                if (t === tabId) {
                    btn.className = "px-5 py-3 font-bold border-b-2 border-emerald-400 text-emerald-400 bg-emerald-500/10 rounded-t-xl transition flex items-center gap-2";
                    content.classList.remove('hidden');
                } else {
                    btn.className = "px-5 py-3 font-bold border-b-2 border-transparent text-zinc-400 hover:text-zinc-200 rounded-t-xl transition flex items-center gap-2";
                    content.classList.add('hidden');
                }
            });
        }

        function setStallionFilter(filterType) {
            currentFilter = filterType;
            ['all', 'unseen', 'favs'].forEach(f => {
                const btn = document.getElementById(`filter-btn-${f}`);
                if (f === filterType) {
                    btn.className = "px-3 py-1.5 rounded-lg font-bold bg-emerald-500/20 text-emerald-300 border border-emerald-500/40 transition shadow-sm";
                } else {
                    btn.className = "px-3 py-1.5 rounded-lg font-bold bg-zinc-800 text-zinc-400 border border-zinc-700 hover:text-zinc-200 transition";
                }
            });
            renderStallions();
        }

        function handleSearch(val) {
            searchQuery = (val || '').toLowerCase().trim();
            renderStallions();
        }

        function toggleFavorite(wallet, event) {
            if (event) event.stopPropagation();
            if (favoriteWallets.has(wallet)) {
                favoriteWallets.delete(wallet);
            } else {
                favoriteWallets.add(wallet);
            }
            localStorage.setItem('pm_favorite_wallets', JSON.stringify(Array.from(favoriteWallets)));
            fetch(`/api/sync_favorites`, {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify(Array.from(favoriteWallets))
            }).catch(() => {});
            updateCounts();
            renderStallions();
            if (currentModalWallet === wallet) updateModalStar();
        }

        function markSeen(wallet) {
            if (!seenWallets.has(wallet)) {
                seenWallets.add(wallet);
                localStorage.setItem('pm_seen_wallets', JSON.stringify(Array.from(seenWallets)));
                fetch(`/api/mark_seen?wallet=${encodeURIComponent(wallet)}`).catch(() => {});
                updateCounts();
                renderStallions();
            }
        }

        function updateCounts() {
            document.getElementById('cnt-all').innerText = rawStallions.length;
            const unseenCount = rawStallions.filter(p => !seenWallets.has(p.wallet_address)).length;
            document.getElementById('cnt-unseen').innerText = unseenCount;
            const favsCount = rawStallions.filter(p => favoriteWallets.has(p.wallet_address)).length;
            document.getElementById('cnt-favs').innerText = favsCount;
        }

        function updateCountdown() {
            const nowSec = Math.floor(Date.now() / 1000);
            const remaining = 300 - (nowSec % 300);
            const mins = Math.floor(remaining / 60);
            const secs = remaining % 60;
            document.getElementById('window-timer').innerText = `${mins}m ${secs < 10 ? '0' : ''}${secs}s`;
        }
        setInterval(updateCountdown, 1000);

        function openModal(wallet) {
            currentModalWallet = wallet;
            markSeen(wallet);

            const p = stallionsMap[wallet];
            if (!p) return;

            document.getElementById('modal-title').innerText = p.pseudonym || 'Trader Profile';
            document.getElementById('modal-wallet').innerText = p.wallet_address;
            updateModalStar();

            const pnl7dFormatted = (p.pnl_7d >= 0 ? '+$' : '-$') + Math.abs(p.pnl_7d || 0).toLocaleString('en-US', {minimumFractionDigits: 2});
            document.getElementById('m-pnl7d').innerText = pnl7dFormatted;

            const pnlClass = (p.all_time_pnl || 0) >= 0 ? 'text-emerald-400' : 'text-rose-400';
            document.getElementById('m-allpnl').className = `text-base font-bold ${pnlClass}`;
            document.getElementById('m-allpnl').innerText = ((p.all_time_pnl || 0) >= 0 ? '+$' : '-$') + Math.abs(p.all_time_pnl || 0).toLocaleString('en-US', {minimumFractionDigits: 2});

            document.getElementById('m-pf').innerText = (p.profit_factor || 0).toFixed(2);
            document.getElementById('m-wr').innerText = (p.win_rate_pct || 0).toFixed(1) + '%';
            document.getElementById('m-dd').innerText = '$' + (p.max_drawdown_usd || 0).toFixed(2);

            const tagsContainer = document.getElementById('modal-tags');
            let tagsHtml = (p.tags || []).map(t => `<span class="px-2 py-0.5 text-[10px] rounded bg-purple-500/20 text-purple-300 border border-purple-500/30 font-mono">${t}</span>`).join('');
            if (p.pnl_7d >= 10000) tagsHtml += `<span class="px-2 py-0.5 text-[10px] rounded bg-amber-500/20 text-amber-300 border border-amber-500/30 font-mono">⚡ STALLION</span>`;
            tagsContainer.innerHTML = tagsHtml;

            document.getElementById('modal-btn-future').href = `https://future.news/address/${p.wallet_address}?tab=history`;
            document.getElementById('modal-btn-poly').href = `https://polymarket.com/profile/${p.wallet_address}`;

            document.getElementById('trader-modal').classList.remove('hidden');
        }

        function updateModalStar() {
            const btn = document.getElementById('modal-btn-star');
            if (favoriteWallets.has(currentModalWallet)) {
                btn.innerText = '⭐';
            } else {
                btn.innerText = '☆';
            }
        }

        function toggleModalFavorite() {
            if (currentModalWallet) toggleFavorite(currentModalWallet);
        }

        function closeModal() {
            document.getElementById('trader-modal').classList.add('hidden');
            currentModalWallet = null;
        }

        function copyWallet() {
            const w = document.getElementById('modal-wallet').innerText;
            navigator.clipboard.writeText(w);
            const btn = document.getElementById('btn-copy');
            btn.innerText = 'Copied!';
            setTimeout(() => { btn.innerText = 'Copy'; }, 1500);
        }

        document.addEventListener('keydown', (e) => {
            if (e.key === 'Escape') closeModal();
        });

        function renderStallions() {
            const tbody = document.getElementById('stallions-body');

            let filtered = rawStallions.filter(p => {
                const w = p.wallet_address;
                const isFav = favoriteWallets.has(w);
                const isSeen = seenWallets.has(w);

                if (currentFilter === 'unseen' && isSeen) return false;
                if (currentFilter === 'favs' && !isFav) return false;

                if (searchQuery) {
                    const pseudonym = (p.pseudonym || '').toLowerCase();
                    if (!w.toLowerCase().includes(searchQuery) && !pseudonym.includes(searchQuery)) {
                        return false;
                    }
                }
                return true;
            });

            if (filtered.length === 0) {
                tbody.innerHTML = `<tr><td colspan="10" class="py-12 text-center text-zinc-500 italic">No Stallions match active filter. Scanning discovered wallets...</td></tr>`;
                return;
            }

            tbody.innerHTML = filtered.map((p, idx) => {
                const w = p.wallet_address;
                const isFav = favoriteWallets.has(w);
                const isSeen = seenWallets.has(w);

                const starIcon = isFav ? '⭐' : '☆';
                const starColor = isFav ? 'text-amber-400' : 'text-zinc-600 hover:text-amber-300';

                const rankBadge = idx === 0 ? '👑 #1' : (idx === 1 ? '🥈 #2' : (idx === 2 ? '🥉 #3' : `#${idx + 1}`));
                const pnl7dFormatted = '+$' + Math.abs(p.pnl_7d).toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
                const pnlClass = p.all_time_pnl >= 0 ? 'text-emerald-400' : 'text-rose-400';
                const pnlFormatted = '+$' + Math.abs(p.all_time_pnl).toLocaleString('en-US', {minimumFractionDigits: 2, maximumFractionDigits: 2});
                const walletShort = w.substring(0, 8) + '...' + w.substring(w.length - 6);
                const displayName = p.pseudonym ? `${p.pseudonym}` : walletShort;

                const statusTag = isFav
                    ? `<span class="px-2 py-0.5 rounded bg-amber-500/20 text-amber-300 border border-amber-500/40 font-bold text-[9px]">⭐ STARRED</span>`
                    : (isSeen
                        ? `<span class="px-2 py-0.5 rounded bg-zinc-800/80 text-zinc-500 border border-zinc-700/60 font-bold text-[9px]">👁️ SEEN</span>`
                        : `<span class="px-2 py-0.5 rounded bg-cyan-500/20 text-cyan-300 border border-cyan-500/40 font-bold text-[9px] pulse-slow">⚡ UNSEEN</span>`);

                const rowBg = isFav ? 'bg-amber-500/5 hover:bg-amber-500/10' : 'hover:bg-zinc-800/60';

                return `
                    <tr class="${rowBg} transition cursor-pointer group" onclick="openModal('${w}')">
                        <td class="py-3.5 px-3 text-center text-base ${starColor}" onclick="toggleFavorite('${w}', event)" title="Toggle Favorite">
                            ${starIcon}
                        </td>
                        <td class="py-3.5 px-3 font-bold text-zinc-400 group-hover:text-purple-400">${rankBadge}</td>
                        <td class="py-3.5 px-4">
                            <div class="font-bold text-cyan-300 group-hover:text-cyan-200 group-hover:underline">${displayName}</div>
                            <div class="text-[10px] text-zinc-500 font-mono">${walletShort}</div>
                        </td>
                        <td class="py-3.5 px-3 text-center">${statusTag}</td>
                        <td class="py-3.5 px-4 text-right font-extrabold text-emerald-400">${pnl7dFormatted}</td>
                        <td class="py-3.5 px-4 text-right font-bold ${pnlClass}">${pnlFormatted}</td>
                        <td class="py-3.5 px-4 text-center text-emerald-400 font-bold">${p.profit_factor.toFixed(2)}</td>
                        <td class="py-3.5 px-4 text-center">
                            <span class="inline-block px-2.5 py-0.5 rounded-md bg-zinc-800/80 text-zinc-200 border border-zinc-700">
                                ${p.win_rate_pct.toFixed(1)}%
                            </span>
                        </td>
                        <td class="py-3.5 px-4 text-right text-rose-400/90">$${p.max_drawdown_usd.toFixed(2)}</td>
                        <td class="py-3.5 px-4 text-center" onclick="event.stopPropagation()">
                            <div class="flex items-center justify-center space-x-1.5">
                                <a href="https://future.news/address/${w}?tab=history" target="_blank" rel="noopener noreferrer"
                                   class="px-2 py-0.5 rounded bg-purple-500/20 text-purple-300 hover:bg-purple-500/40 text-[10px] transition">
                                   Future
                                </a>
                                <a href="https://polymarket.com/profile/${w}" target="_blank" rel="noopener noreferrer"
                                   class="px-2 py-0.5 rounded bg-cyan-500/20 text-cyan-300 hover:bg-cyan-500/40 text-[10px] transition">
                                   Poly
                                </a>
                            </div>
                        </td>
                    </tr>
                `;
            }).join('');
        }

        function updateHeartbeatUI(hbs) {
            const nowSec = Math.floor(Date.now() / 1000);
            const components = [
                { id: 'web', key: 'web_server', label: 'Web Server' },
                { id: 'file', key: 'file_monitor', label: 'File Monitor' },
                { id: 'fetcher', key: 'fetcher', label: 'Profile Fetcher' }
            ];

            components.forEach(c => {
                const lastPing = hbs[c.key] || 0;
                const diff = lastPing > 0 ? Math.max(0, Math.floor(nowSec - lastPing)) : 999;
                const elBox = document.getElementById(`hb-${c.id}`);

                if (diff > 30) {
                    elBox.className = "px-2.5 py-1 rounded bg-rose-500/20 text-rose-400 border border-rose-500/40 font-bold pulse-slow";
                    elBox.innerHTML = `🔴 CRITICAL: ${c.label} FROZEN (${diff}s ago)`;
                } else {
                    elBox.className = "px-2.5 py-1 rounded bg-emerald-500/10 text-emerald-400 border border-emerald-500/30 font-bold";
                    elBox.innerHTML = `🟢 ${c.label}: Active (<span id="hb-${c.id}-sec">${diff}s ago</span>)`;
                }
            });
        }

        function processPayload(data) {
            document.getElementById('stat-uptime').innerText = data.stats.uptime + 's';
            document.getElementById('stat-wallets').innerText = data.stats.discovered_wallets;
            document.getElementById('stat-pending').innerText = data.stats.queue_pending;
            document.getElementById('stat-unseen').innerText = data.stats.unseen_stallions || 0;
            document.getElementById('stat-starred').innerText = data.stats.starred_stallions || 0;
            document.getElementById('stat-evaluated').innerText = data.stats.total_evaluated || 0;
            document.getElementById('window-time').innerText = data.stats.current_window_time;

            updateHeartbeatUI(data.heartbeats || {});

            rawStallions = data.stallions || [];
            stallionsMap = {};
            rawStallions.forEach(p => { stallionsMap[p.wallet_address] = p; });

            updateCounts();
            renderStallions();

            const logBox = document.getElementById('diagnostic-console');
            if (data.logs && data.logs.length > 0) {
                logBox.innerHTML = data.logs.map(l => {
                    const isAccept = l.includes('ACCEPT');
                    const isErr = l.includes('ERROR') || l.includes('TRACEBACK');
                    const color = isAccept ? 'text-emerald-400 font-bold' : (isErr ? 'text-rose-400 font-semibold' : 'text-zinc-400');
                    return `<div class="${color}">${l}</div>`;
                }).join('');
            }
        }

        function initSSE() {
            try {
                if (window.evtSource) {
                    window.evtSource.close();
                }
                const evtSource = new EventSource("/api/stream");
                window.evtSource = evtSource;

                evtSource.onmessage = function(e) {
                    lastSseTime = Date.now();
                    try {
                        const data = JSON.parse(e.data);
                        processPayload(data);
                    } catch (err) {
                        console.error("SSE parse error", err);
                    }
                };

                evtSource.onerror = function() {
                    evtSource.close();
                    setTimeout(initSSE, 1000);
                };
            } catch (err) {
                setTimeout(initSSE, 2000);
            }
        }

        setInterval(() => {
            if (Date.now() - lastSseTime > 5000) {
                lastSseTime = Date.now();
                initSSE();
            }
        }, 2500);

        async function fallbackPoll() {
            try {
                const res = await fetch('/api/data');
                if (res.ok) {
                    const data = await res.json();
                    processPayload(data);
                }
            } catch (e) {}
        }

        initSSE();
        fallbackPoll();
    </script>
</body>
</html>
"""

# ===========================================================================
# HTTP SERVER & REQUEST HANDLER
# ===========================================================================
class ThreadedHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True
    allow_reuse_address = True

class DashboardHTTPRequestHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def get_serialized_state_payload(self) -> str:
        STATE.update_heartbeat("web_server")

        with STATE.lock:
            fav_set = set(STATE.favorite_wallets)
            seen_set = set(STATE.seen_wallets)

            filtered_stallions = []
            unseen_count = 0
            starred_count = 0

            for w, profile in STATE.analyzed_db.items():
                w_lower = w.lower()
                is_fav = w_lower in fav_set
                is_unseen = w_lower not in seen_set

                if is_fav:
                    starred_count += 1
                if is_unseen:
                    unseen_count += 1

                if is_fav or is_unseen:
                    p_copy = dict(profile)
                    p_copy['is_favorite'] = is_fav
                    p_copy['is_unseen'] = is_unseen
                    filtered_stallions.append(p_copy)

            discovered_count = len(STATE.seen_wallets)
            fetched_count = len(STATE.fetched_wallets)
            total_eval_count = len(STATE.all_evaluations_db)
            q_size = STATE.queue.qsize() if STATE.queue is not None else 0

            live_trades = sorted(list(STATE.live_trades_feed), key=lambda x: x.get('ts', 0), reverse=True)[:30]
            heartbeats = dict(STATE.heartbeats)
            logs = list(STATE.system_logs)

        win_start_ts = get_ny_next_5m_expiry_ts()
        win_end_ts = win_start_ts + 300

        dt_start_loc = datetime.fromtimestamp(win_start_ts)
        dt_end_loc = datetime.fromtimestamp(win_end_ts)
        dt_start_utc = datetime.fromtimestamp(win_start_ts, tz=timezone.utc)
        dt_end_utc = datetime.fromtimestamp(win_end_ts, tz=timezone.utc)

        window_str = f"{dt_start_loc.strftime('%H:%M')}-{dt_end_loc.strftime('%H:%M')} Local ({dt_start_utc.strftime('%H:%M')}-{dt_end_utc.strftime('%H:%M')} UTC)"

        payload = {
            "stats": {
                "uptime": round(time.time() - START_TIME, 1),
                "discovered_wallets": discovered_count,
                "fetched_wallets_count": fetched_count,
                "queue_pending": q_size,
                "unseen_stallions": unseen_count,
                "starred_stallions": starred_count,
                "total_evaluated": total_eval_count,
                "current_window_ts": win_start_ts,
                "current_window_time": window_str
            },
            "stallions": sorted(filtered_stallions, key=lambda x: (x.get('pnl_7d', 0), x.get('all_time_pnl', 0)), reverse=True),
            "trades": live_trades,
            "heartbeats": heartbeats,
            "logs": logs
        }
        return json.dumps(payload)

    def do_GET(self):
        try:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path

            if path == '/' or path == '/index.html':
                self.send_response(200)
                self.send_header('Content-Type', 'text/html; charset=utf-8')
                self.end_headers()
                self.wfile.write(HTML_TEMPLATE.encode('utf-8'))

            elif path.startswith('/api/mark_seen'):
                query = urllib.parse.parse_qs(parsed.query)
                w = query.get('wallet', [''])[0]
                if w:
                    STATE.mark_wallet_seen(w)
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Access-Control-Allow-Origin', '*')
                self.end_headers()
                self.wfile.write(b'{"status":"ok"}')

            elif path == '/api/stream':
                self.send_response(200)
                self.send_header('Content-Type', 'text/event-stream')
                self.send_header('Cache-Control', 'no-cache, no-transform')
                self.send_header('Connection', 'keep-alive')
                self.send_header('X-Accel-Buffering', 'no')
                self.send_header('Access-Control-Allow-Origin', '*')
                self.end_headers()

                try:
                    self.wfile.write(b"retry: 1000\n\n")
                    self.wfile.flush()

                    while True:
                        payload_json = self.get_serialized_state_payload()
                        msg = f"data: {payload_json}\n\n"
                        self.wfile.write(msg.encode('utf-8'))
                        self.wfile.flush()
                        time.sleep(0.5)
                except (BrokenPipeError, ConnectionResetError, socket.error, Exception):
                    pass

            elif path == '/api/data':
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Access-Control-Allow-Origin', '*')
                self.end_headers()
                payload_json = self.get_serialized_state_payload()
                self.wfile.write(payload_json.encode('utf-8'))

            else:
                self.send_response(404)
                self.end_headers()
        except Exception:
            pass

    def do_POST(self):
        try:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path

            if path == '/api/sync_favorites':
                content_length = int(self.headers.get('Content-Length', 0))
                body = self.rfile.read(content_length).decode('utf-8') if content_length > 0 else '[]'
                try:
                    fav_list = json.loads(body)
                    if isinstance(fav_list, list):
                        with STATE.lock:
                            STATE.favorite_wallets = set(w.lower() for w in fav_list if isinstance(w, str))
                        safe_write_json_sync(FILE_FAVORITE_WALLETS_JSON, list(STATE.favorite_wallets))
                except Exception:
                    pass
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                self.wfile.write(b'{"status":"ok"}')
            else:
                self.send_response(404)
                self.end_headers()
        except Exception:
            pass

async def background_persister():
    while True:
        await asyncio.sleep(10.0)
        try:
            STATE.save_to_disk()
        except Exception as e:
            STATE.log("BackgroundPersister", f"Save error: {e}", is_error=True)

def start_web_server():
    server_address = ('0.0.0.0', PORT)
    httpd = ThreadedHTTPServer(server_address, DashboardHTTPRequestHandler)
    print(f"\n🚀 Polymarket BTC 5M Intelligence Dashboard running at: http://localhost:{PORT}")
    httpd.serve_forever()

async def main_engine():
    STATE.queue = asyncio.Queue()
    STATE.load_from_disk()

    await verify_credentials_or_crash()

    persister_task = asyncio.create_task(background_persister())
    monitor_task = asyncio.create_task(file_monitor_task())
    fetcher = FetcherEngine()
    fetcher_task = asyncio.create_task(fetcher.run())

    try:
        await asyncio.gather(persister_task, monitor_task, fetcher_task)
    except Exception as e:
        STATE.log("MainEngine", f"Fatal loop error: {e}", is_error=True)

if __name__ == '__main__':
    try:
        server_thread = threading.Thread(target=start_web_server, daemon=True)
        server_thread.start()

        time.sleep(0.5)
        webbrowser.open(f"http://localhost:{PORT}")

        asyncio.run(main_engine())
    except KeyboardInterrupt:
        print("\nSaving data and shutting down gracefully...")
        STATE.save_to_disk()
        sys.exit(0)
    except Exception as fatal_e:
        print(f"\nFATAL EXCEPTION: {fatal_e}", file=sys.stderr)
        traceback.print_exc()
        sys.exit(1)
