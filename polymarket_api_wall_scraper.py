# # #!/usr/bin/env python3
# # """
# # POLYMARKET GAMMA & DATA API DIRECT WALLET SCRAPER
# # =================================================
# #  - ZERO SELENIUM DEPENDENCIES. Lightweight Direct REST API Scraper.
# #  - Connects directly to Polymarket Gamma API (gamma-api.polymarket.com),
# #    Polymarket Data API (data-api.polymarket.com), and Future.News REST APIs.
# #  - Uses exact 5M timestamp calculations (btc-updown-5m-{expiry_ts}).
# #  - Applies deep regex scanning across raw JSON responses for 0x... wallet extraction.
# #  - Appends discovered unique wallets to 'discovered_wallets.txt'.
# # """

# # import sys
# # import time
# # import json
# # import os
# # import re
# # import urllib.request
# # import urllib.error
# # import urllib.parse
# # from datetime import datetime, timezone
# # from typing import Optional, Dict, List, Set, Any, Tuple

# # FILE_DISCOVERED_WALLETS = "discovered_wallets.txt"

# # AUTHORIZATION_BEARER = "Bearer YOUR_FUTURE_NEWS_TOKEN_HERE"

COOKIE_HEADER = (
# #     "g_state={\"i_l\":0,\"i_ll\":1788484208732,\"i_b\":\"wk5OTPgj7BoVuNwAd0ClXEq7mL7gPKrKCD/lhRyerYs\",\"i_e\":{\"enable_itp_optimization\":24},\"i_et\":1788484208732}; "
# #     "_did=5fe91862fcbb550a803a1285e00e31f4; "
# #     "_wt=AWqjVPlFKITiU0I6ahcLP8AlnBJ9FuLQHco8nwk; "
# #     "_csrf=n0dPbqGImaBOI1dhun68szyw1ltfEwRE; "
# #     "sid=future%7C9d8420b6af99c7499986585b1726c1fa; "
# #     "_ga_UGLVBMV4Z0=GS1.2.1788504321678711.c8b0262b9a7b532751492668dc3d263e.17LRYzoxTt3Jqs%2BObq2Isg%3D%3D.UQc5rUKUnyt63T9dky4jEw%3D%3D.wplYKqUtb9PXKEU9wFrGZA%3D%3D.RTzfgIXeTAd6KgvT7gE2qg%3D%3D; "
# #     "cf_clearance=YOUR_CF_CLEARANCE_COOKIE_HERE; "
# #     "__cf_bm=tsF9vP8DqZxEU0bPQg1CZB8zeNdhHr0t42oADDLRD7o-1788505831.0206115-1.0.1.1-4HdY6j7xlr4aMaLVJHy9f2PXPxGACQcMRWb6rMaABBFM1GNenMND4IqFmSDNRzIP52hkY1FCZDrYFOANTLB8t9VILozM3K_ldCLETdM39z2z5n1bsHkkHS1miNqo00.I"
# # )

# # USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/152.0.0.0 Safari/537.36"

# # # ===========================================================================
# # # TIME & WINDOW UTILITIES
# # # ===========================================================================
# # def get_ny_next_5m_expiry_ts() -> int:
# #     """Returns exact 5-minute window START epoch timestamp for active market URL slug."""
# #     now_ts = int(time.time())
# #     return (now_ts // 300) * 300

# # def get_window_time_str(ts_sec: int) -> str:
# #     """Calculates local and UTC time labels for active window."""
# #     dt_loc = datetime.fromtimestamp(ts_sec)
# #     dt_utc = datetime.fromtimestamp(ts_sec, tz=timezone.utc)
# #     return f"{dt_loc.strftime('%H:%M')} Local ({dt_utc.strftime('%H:%M')} UTC)"

# # # ===========================================================================
# # # DISK HELPERS
# # # ===========================================================================
# # def load_known_wallets() -> set:
# #     """Loads existing discovered wallets into memory to prevent duplicates."""
# #     if not os.path.exists(FILE_DISCOVERED_WALLETS):
# #         return set()
# #     try:
# #         with open(FILE_DISCOVERED_WALLETS, "r", encoding="utf-8") as f:
# #             return set(line.strip().lower() for line in f if line.strip())
# #     except Exception:
# #         return set()

# # def append_wallets_batch(new_wallets: list, known_set: set) -> int:
# #     """Appends a list of new unique wallet addresses to disk in a single file operation."""
# #     if not new_wallets:
# #         return 0

# #     to_write = []
# #     for w in new_wallets:
# #         w_clean = w.strip().lower()
# #         if w_clean.startswith("0x") and len(w_clean) == 42 and w_clean not in known_set:
# #             known_set.add(w_clean)
# #             to_write.append(w_clean + "\n")

# #     if to_write:
# #         try:
# #             with open(FILE_DISCOVERED_WALLETS, "a", encoding="utf-8") as f:
# #                 f.writelines(to_write)
# #         except Exception as e:
# #             print(f"❌ Disk write error: {e}", file=sys.stderr)

# #     return len(to_write)

# # # ===========================================================================
# # # HTTP FETCH HELPERS WITH DIAGNOSTIC DEBUG OUTPUT
# # # ===========================================================================
# # def fetch_raw_api(url: str, is_future_news: bool = False, timeout: float = 6.0) -> Tuple[Optional[str], int]:
# #     headers = {
# #         "accept": "application/json, text/plain, */*",
# #         "accept-language": "en-US,en;q=0.9",
# #         "user-agent": USER_AGENT,
# #     }
# #     if is_future_news:
# #         headers["authorization"] = AUTHORIZATION_BEARER
# #         headers["cookie"] = COOKIE_HEADER
# #         headers["referer"] = "https://future.news/"
# #         headers["origin"] = "https://future.news"
# #     else:
# #         headers["referer"] = "https://polymarket.com/"
# #         headers["origin"] = "https://polymarket.com"

# #     try:
# #         req = urllib.request.Request(url, headers=headers)
# #         with urllib.request.urlopen(req, timeout=timeout) as resp:
# #             if resp.status == 200:
# #                 raw_text = resp.read().decode('utf-8')
# #                 return raw_text, resp.status
# #             else:
# #                 return None, resp.status
# #     except urllib.error.HTTPError as http_err:
# #         return None, http_err.code
# #     except Exception:
# #         return None, 0

# # def extract_wallets_from_text(raw_text: str) -> list:
# #     """Deep regex scan across raw JSON payload for all 42-character 0x... wallet addresses."""
# #     if not raw_text:
# #         return []
# #     matches = re.findall(r"0x[a-fA-F0-9]{40}", raw_text)
# #     return [m.lower() for m in matches]

# # # ===========================================================================
# # # MAIN POLYMARKET & FUTURE.NEWS DIRECT REST SCRAPER LOOP
# # # ===========================================================================
# # def run_polymarket_direct_api_scraper():
# #     known_wallets = load_known_wallets()
# #     current_window_ts = 0

# #     print(f"🔥 Polymarket Direct REST API Wallet Scraper Active.")
# #     print(f"📁 Target Output File: '{FILE_DISCOVERED_WALLETS}' (Known Wallets: {len(known_wallets)})")

# #     while True:
# #         try:
# #             win_start_ts = get_ny_next_5m_expiry_ts()
# #             slug = f"btc-updown-5m-{win_start_ts}"
# #             slug_alt = f"btc-up-down-5m-{win_start_ts}"

# #             # WINDOW SWITCH DETECTED
# #             if win_start_ts != current_window_ts:
# #                 current_window_ts = win_start_ts
# #                 t_str = time.strftime('%H:%M:%S')
# #                 print(f"\n[{t_str}] ⏰ [WINDOW SWITCH DETECTED] Target Window: {get_window_time_str(win_start_ts)} | Slug: {slug}")

# #             # 1. Fetch Polymarket Gamma API Event Metadata
# #             gamma_url = f"https://gamma-api.polymarket.com/events?slug={slug}"
# #             raw_gamma, gamma_status = fetch_raw_api(gamma_url, is_future_news=False)
            
# #             condition_ids = []
# #             if raw_gamma:
# #                 try:
# #                     gamma_json = json.loads(raw_gamma)
# #                     if isinstance(gamma_json, list) and len(gamma_json) > 0:
# #                         evt = gamma_json[0]
# #                         markets = evt.get('markets', [])
# #                         for m in markets:
# #                             cid = m.get('conditionId') or m.get('id')
# #                             if cid:
# #                                 condition_ids.append(cid)
# #                 except Exception:
# #                     pass

# #             # 2. Build list of all API endpoints to query
# #             api_targets = [
# #                 (f"https://future.news/fda/api/v1/market/activity?event_slug={slug}&limit=100", True),
# #                 (f"https://future.news/fda/api/v1/market?event_slug={slug}&limit=100", True),
# #                 (f"https://gamma-api.polymarket.com/events?slug={slug}", False),
# #                 (f"https://gamma-api.polymarket.com/events?slug={slug_alt}", False),
# #                 (f"https://data-api.polymarket.com/trades?limit=100", False),
# #             ]

# #             # Add market condition ID endpoints if resolved from Gamma API
# #             for cid in condition_ids:
# #                 api_targets.append((f"https://data-api.polymarket.com/trades?market={cid}", False))
# #                 api_targets.append((f"https://clob.polymarket.com/trades?market={cid}", False))

# #             extracted_wallets = []
# #             successful_responses = 0

# #             for url, is_fn in api_targets:
# #                 raw_resp, status = fetch_raw_api(url, is_future_news=is_fn)
# #                 if raw_resp:
# #                     successful_responses += 1
# #                     found_wallets = extract_wallets_from_text(raw_resp)
# #                     extracted_wallets.extend(found_wallets)

# #             added_count = append_wallets_batch(extracted_wallets, known_wallets)

# #             t_str = time.strftime('%H:%M:%S')
# #             print(f"[{t_str}] ⚡ [API SCRAPE CYCLE] Slug: {slug} | Endpoint Hits: {successful_responses}/{len(api_targets)} | Wallets Extracted: {len(extracted_wallets)} | Added +{added_count} NEW unique wallets (Total Disk: {len(known_wallets)})")

# #             time.sleep(2.0)

# #         except KeyboardInterrupt:
# #             raise
# #         except Exception as e:
# #             print(f"❌ Scraper loop error: {e}", file=sys.stderr)
# #             time.sleep(2.0)

# # if __name__ == "__main__":
# #     try:
# #         run_polymarket_direct_api_scraper()
# #     except KeyboardInterrupt:
# #         print("\nStopping Polymarket Direct API Scraper gracefully...")
# #         sys.exit(0)

# #!/usr/bin/env python3
# """
# POLYMARKET PURE NATIVE PUBLIC REST API WALLET SCRAPER
# =====================================================
#  - ZERO SELENIUM & ZERO FUTURE.NEWS DEPENDENCIES.
#  - Requires NO authorization bearer tokens or cookies.
#  - Operates 100% on public Polymarket endpoints:
#      - Gamma API (gamma-api.polymarket.com)
#      - Data API (data-api.polymarket.com)
#      - CLOB API (clob.polymarket.com)
#  - Resolves market conditionId and clobTokenIds for active BTC 5M markets.
#  - Extracts unique trader wallets (0x...) and appends them to 'discovered_wallets.txt'.
# """

# import sys
# import time
# import json
# import os
# import re
# import urllib.request
# import urllib.error
# import urllib.parse
# from datetime import datetime, timezone
# from typing import Optional, Dict, List, Set, Any, Tuple

# FILE_DISCOVERED_WALLETS = "discovered_wallets.txt"
# USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/152.0.0.0 Safari/537.36"

# # ===========================================================================
# # TIME & WINDOW UTILITIES
# # ===========================================================================
# def get_ny_next_5m_expiry_ts() -> int:
#     """Returns exact 5-minute window START epoch timestamp for active market URL slug."""
#     now_ts = int(time.time())
#     return (now_ts // 300) * 300

# def get_window_time_str(ts_sec: int) -> str:
#     """Calculates local and UTC time labels for active window."""
#     dt_loc = datetime.fromtimestamp(ts_sec)
#     dt_utc = datetime.fromtimestamp(ts_sec, tz=timezone.utc)
#     return f"{dt_loc.strftime('%H:%M')} Local ({dt_utc.strftime('%H:%M')} UTC)"

# # ===========================================================================
# # DISK HELPERS
# # ===========================================================================
# def load_known_wallets() -> set:
#     if not os.path.exists(FILE_DISCOVERED_WALLETS):
#         return set()
#     try:
#         with open(FILE_DISCOVERED_WALLETS, "r", encoding="utf-8") as f:
#             return set(line.strip().lower() for line in f if line.strip())
#     except Exception:
#         return set()

# def append_wallets_batch(new_wallets: list, known_set: set) -> int:
#     if not new_wallets:
#         return 0

#     to_write = []
#     for w in new_wallets:
#         w_clean = w.strip().lower()
#         if w_clean.startswith("0x") and len(w_clean) == 42 and w_clean not in known_set:
#             known_set.add(w_clean)
#             to_write.append(w_clean + "\n")

#     if to_write:
#         try:
#             with open(FILE_DISCOVERED_WALLETS, "a", encoding="utf-8") as f:
#                 f.writelines(to_write)
#         except Exception as e:
#             print(f"❌ Disk write error: {e}", file=sys.stderr)

#     return len(to_write)

# # ===========================================================================
# # PUBLIC POLYMARKET HTTP FETCH HELPERS
# # ===========================================================================
# def fetch_public_polymarket_api(url: str, timeout: float = 6.0) -> Tuple[Optional[str], int]:
#     headers = {
#         "accept": "application/json, text/plain, */*",
#         "accept-language": "en-US,en;q=0.9",
#         "user-agent": USER_AGENT,
#         "referer": "https://polymarket.com/",
#         "origin": "https://polymarket.com"
#     }

#     try:
#         req = urllib.request.Request(url, headers=headers)
#         with urllib.request.urlopen(req, timeout=timeout) as resp:
#             if resp.status == 200:
#                 raw_text = resp.read().decode('utf-8')
#                 return raw_text, resp.status
#             else:
#                 return None, resp.status
#     except urllib.error.HTTPError as http_err:
#         return None, http_err.code
#     except Exception:
#         return None, 0

# def extract_wallets_from_text(raw_text: str) -> list:
#     """Deep regex scan across raw JSON payload for all 42-character 0x... wallet addresses."""
#     if not raw_text:
#         return []
#     matches = re.findall(r"0x[a-fA-F0-9]{40}", raw_text)
#     return [m.lower() for m in matches]

# # ===========================================================================
# # MAIN POLYMARKET NATIVE REST SCRAPER LOOP
# # ===========================================================================
# def run_polymarket_native_api_scraper():
#     known_wallets = load_known_wallets()
#     current_window_ts = 0

#     print(f"🔥 Polymarket Native Public REST API Scraper Active.")
#     print(f"📁 Target Output File: '{FILE_DISCOVERED_WALLETS}' (Known Wallets: {len(known_wallets)})")

#     while True:
#         try:
#             win_start_ts = get_ny_next_5m_expiry_ts()
#             slug = f"btc-updown-5m-{win_start_ts}"

#             # WINDOW SWITCH DETECTED
#             if win_start_ts != current_window_ts:
#                 current_window_ts = win_start_ts
#                 t_str = time.strftime('%H:%M:%S')
#                 print(f"\n[{t_str}] ⏰ [WINDOW SWITCH DETECTED] Target Window: {get_window_time_str(win_start_ts)} | Slug: {slug}")

#             # 1. Fetch Polymarket Gamma API Event Metadata strictly for the active BTC 5M slug
#             gamma_url = f"https://gamma-api.polymarket.com/events?slug={slug}"
#             raw_gamma, gamma_status = fetch_public_polymarket_api(gamma_url)
            
#             condition_ids = []
#             clob_token_ids = []

#             if raw_gamma:
#                 try:
#                     gamma_json = json.loads(raw_gamma)
#                     if isinstance(gamma_json, list) and len(gamma_json) > 0:
#                         evt = gamma_json[0]
#                         markets = evt.get('markets', [])
#                         for m in markets:
#                             cid = m.get('conditionId') or m.get('id')
#                             if cid:
#                                 condition_ids.append(cid)
                            
#                             # Resolve UP/DOWN CLOB Token IDs
#                             tokens_raw = m.get('clobTokenIds')
#                             if isinstance(tokens_raw, str):
#                                 try:
#                                     tokens_raw = json.loads(tokens_raw)
#                                 except Exception:
#                                     pass
#                             if isinstance(tokens_raw, list):
#                                 clob_token_ids.extend(tokens_raw)
#                 except Exception:
#                     pass

#             # 2. Build target API endpoints list using resolved token and condition IDs
#             api_targets = []

#             for tid in clob_token_ids:
#                 api_targets.append(f"https://data-api.polymarket.com/trades?clobTokenId={tid}")
#                 api_targets.append(f"https://clob.polymarket.com/trades?asset_id={tid}")

#             for cid in condition_ids:
#                 api_targets.append(f"https://data-api.polymarket.com/trades?market={cid}")
#                 api_targets.append(f"https://clob.polymarket.com/trades?market={cid}")

#             extracted_wallets = []
#             successful_responses = 0

#             # 3. Query resolved public trade endpoints
#             for url in api_targets:
#                 raw_resp, status = fetch_public_polymarket_api(url)
#                 if raw_resp:
#                     successful_responses += 1
#                     found_wallets = extract_wallets_from_text(raw_resp)
#                     extracted_wallets.extend(found_wallets)

#             added_count = append_wallets_batch(extracted_wallets, known_wallets)

#             t_str = time.strftime('%H:%M:%S')
#             print(f"[{t_str}] ⚡ [NATIVE POLYMARKET SCRAPE] Slug: {slug} | Tokens Resolved: {len(clob_token_ids)} | Hits: {successful_responses}/{len(api_targets)} | Wallets Extracted: {len(extracted_wallets)} | Added +{added_count} NEW wallets (Total Disk: {len(known_wallets)})")

#             time.sleep(2.0)

#         except KeyboardInterrupt:
#             raise
#         except Exception as e:
#             print(f"❌ Scraper loop error: {e}", file=sys.stderr)
#             time.sleep(2.0)

# if __name__ == "__main__":
#     try:
#         run_polymarket_native_api_scraper()
#     except KeyboardInterrupt:
#         print("\nStopping Polymarket Native Public API Scraper gracefully...")
#         sys.exit(0)

#!/usr/bin/env python3
"""
POLYMARKET PURE NATIVE REST API MULTI-ASSET WALLET SCRAPER
===========================================================
 - ZERO SELENIUM DEPENDENCIES. Pure Unauthenticated Polymarket REST API Scraper.
 - Multi-Asset Coverage: Cycles across BTC, ETH, and XRP (5M & 15M markets).
 - Queries Polymarket's Gamma API (gamma-api.polymarket.com), Data API, and CLOB API.
 - Extracts unique candidate trader wallets (0x...) and appends them to 'discovered_wallets.txt'.
"""

import sys
import time
import json
import os
import re
import urllib.request
import urllib.error
import urllib.parse
from datetime import datetime, timezone
from typing import Optional, Dict, List, Set, Any, Tuple

FILE_DISCOVERED_WALLETS = "discovered_wallets.txt"
USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/152.0.0.0 Safari/537.36"

# ===========================================================================
# TIME & WINDOW UTILITIES
# ===========================================================================
def get_5m_expiry_ts() -> int:
    """Returns exact 5-minute window START epoch timestamp."""
    now_ts = int(time.time())
    return (now_ts // 300) * 300

def get_15m_expiry_ts() -> int:
    """Returns exact 15-minute window START epoch timestamp."""
    now_ts = int(time.time())
    return (now_ts // 900) * 900

def get_window_time_str(ts_sec: int) -> str:
    dt_loc = datetime.fromtimestamp(ts_sec)
    dt_utc = datetime.fromtimestamp(ts_sec, tz=timezone.utc)
    return f"{dt_loc.strftime('%H:%M')} Local ({dt_utc.strftime('%H:%M')} UTC)"

# ===========================================================================
# DISK HELPERS
# ===========================================================================
def load_known_wallets() -> set:
    if not os.path.exists(FILE_DISCOVERED_WALLETS):
        return set()
    try:
        with open(FILE_DISCOVERED_WALLETS, "r", encoding="utf-8") as f:
            return set(line.strip().lower() for line in f if line.strip())
    except Exception:
        return set()

def append_wallets_batch(new_wallets: list, known_set: set) -> int:
    if not new_wallets:
        return 0

    to_write = []
    for w in new_wallets:
        w_clean = w.strip().lower()
        if w_clean.startswith("0x") and len(w_clean) == 42 and w_clean not in known_set:
            known_set.add(w_clean)
            to_write.append(w_clean + "\n")

    if to_write:
        try:
            with open(FILE_DISCOVERED_WALLETS, "a", encoding="utf-8") as f:
                f.writelines(to_write)
        except Exception as e:
            print(f"❌ Disk write error: {e}", file=sys.stderr)

    return len(to_write)

# ===========================================================================
# PUBLIC POLYMARKET HTTP FETCH HELPERS
# ===========================================================================
def fetch_public_polymarket_api(url: str, timeout: float = 6.0) -> Tuple[Optional[str], int]:
    headers = {
        "accept": "application/json, text/plain, */*",
        "accept-language": "en-US,en;q=0.9",
        "user-agent": USER_AGENT,
        "referer": "https://polymarket.com/",
        "origin": "https://polymarket.com"
    }

    try:
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status == 200:
                raw_text = resp.read().decode('utf-8')
                return raw_text, resp.status
            else:
                return None, resp.status
    except urllib.error.HTTPError as http_err:
        return None, http_err.code
    except Exception:
        return None, 0

def extract_wallets_from_text(raw_text: str) -> list:
    """Deep regex scan across raw JSON payload for all 42-character 0x... wallet addresses."""
    if not raw_text:
        return []
    matches = re.findall(r"0x[a-fA-F0-9]{40}", raw_text)
    return [m.lower() for m in matches]

# ===========================================================================
# MAIN MULTI-ASSET DIRECT REST SCRAPER LOOP
# ===========================================================================
def run_multi_asset_direct_api_scraper():
    known_wallets = load_known_wallets()

    print(f"🔥 Polymarket Native Multi-Asset REST API Scraper Active (BTC / ETH / XRP).")
    print(f"📁 Target Output File: '{FILE_DISCOVERED_WALLETS}' (Known Wallets: {len(known_wallets)})\n")

    while True:
        try:
            ts_5m = get_5m_expiry_ts()
            ts_15m = get_15m_expiry_ts()

            # Active Target Market Slugs across BTC, ETH, and XRP
            target_slugs = [
                f"btc-updown-5m-{ts_5m}",
                f"eth-updown-15m-{ts_15m}",
                f"eth-updown-5m-{ts_5m}",
                f"xrp-updown-15m-{ts_15m}",
                f"xrp-updown-5m-{ts_5m}"
            ]

            total_extracted_this_pass = 0
            total_added_this_pass = 0

            for slug in target_slugs:
                # 1. Resolve condition IDs & clobTokenIds via Polymarket Gamma API
                gamma_url = f"https://gamma-api.polymarket.com/events?slug={slug}"
                raw_gamma, _ = fetch_public_polymarket_api(gamma_url)
                
                condition_ids = []
                clob_token_ids = []

                if raw_gamma:
                    try:
                        gamma_json = json.loads(raw_gamma)
                        if isinstance(gamma_json, list) and len(gamma_json) > 0:
                            evt = gamma_json[0]
                            markets = evt.get('markets', [])
                            for m in markets:
                                cid = m.get('conditionId') or m.get('id')
                                if cid:
                                    condition_ids.append(cid)
                                
                                tokens_raw = m.get('clobTokenIds')
                                if isinstance(tokens_raw, str):
                                    try:
                                        tokens_raw = json.loads(tokens_raw)
                                    except Exception:
                                        pass
                                if isinstance(tokens_raw, list):
                                    clob_token_ids.extend(tokens_raw)
                    except Exception:
                        pass

                # 2. Build target trade endpoints
                api_targets = []
                for tid in clob_token_ids:
                    api_targets.append(f"https://data-api.polymarket.com/trades?clobTokenId={tid}")
                    api_targets.append(f"https://clob.polymarket.com/trades?asset_id={tid}")

                for cid in condition_ids:
                    api_targets.append(f"https://data-api.polymarket.com/trades?market={cid}")
                    api_targets.append(f"https://clob.polymarket.com/trades?market={cid}")

                slug_wallets = []
                for url in api_targets:
                    raw_resp, _ = fetch_public_polymarket_api(url)
                    if raw_resp:
                        found_wallets = extract_wallets_from_text(raw_resp)
                        slug_wallets.extend(found_wallets)

                added_count = append_wallets_batch(slug_wallets, known_wallets)
                total_extracted_this_pass += len(slug_wallets)
                total_added_this_pass += added_count

            t_str = time.strftime('%H:%M:%S')
            print(f"[{t_str}] ⚡ [MULTI-ASSET SCRAPE PASS COMPLETE] Markets Scanned: BTC/ETH/XRP (5M/15M) | Total Extracted: {total_extracted_this_pass} | Added +{total_added_this_pass} NEW wallets (Total Disk: {len(known_wallets)})")

            time.sleep(2.0)

        except KeyboardInterrupt:
            raise
        except Exception as e:
            print(f"❌ Scraper loop error: {e}", file=sys.stderr)
            time.sleep(2.0)

if __name__ == "__main__":
    try:
        run_multi_asset_direct_api_scraper()
    except KeyboardInterrupt:
        print("\nStopping Polymarket Direct Multi-Asset Scraper gracefully...")
        sys.exit(0)