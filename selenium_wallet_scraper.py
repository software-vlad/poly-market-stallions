# # # #!/usr/bin/env python3
# # # """
# # # POLYMARKET / FUTURE.NEWS FAST WALLET SCRAPER (SELENIUM PROCESS)
# # # ================================================================
# # #  - Dedicated, pure Selenium browser worker.
# # #  - Continuously refreshes active 5M market page as fast as possible (no delays).
# # #  - Intercepts XHR market endpoints (/fda/api/v1/market?).
# # #  - Extracts unique candidate trader wallets (0x...) and appends them line-by-line
# # #    directly to 'discovered_wallets.txt'.
# # # """

# # # import sys
# # # import time
# # # import json
# # # import re
# # # import os
# # # from datetime import datetime, timezone, timedelta

# # # FILE_DISCOVERED_WALLETS = "discovered_wallets.txt"

# # # def get_ny_next_5m_expiry_ts() -> int:
# # #     """Calculates active 5M window start timestamp."""
# # #     now_ts = int(time.time())
# # #     return (now_ts // 300) * 300

# # # def safe_append_wallet(wallet_address: str, known_set: set):
# # #     """Appends unique valid wallet address line-by-line to disk."""
# # #     w_clean = wallet_address.strip().lower()
# # #     if not w_clean.startswith("0x") or len(w_clean) != 42:
# # #         return
# # #     if w_clean not in known_set:
# # #         known_set.add(w_clean)
# # #         try:
# # #             with open(FILE_DISCOVERED_WALLETS, "a", encoding="utf-8") as f:
# # #                 f.write(w_clean + "\n")
# # #             print(f"⚡ [DISCOVERED] Added new wallet: {w_clean}")
# # #         except Exception as e:
# # #             print(f"❌ Disk write error: {e}", file=sys.stderr)

# # # def load_known_wallets() -> set:
# # #     """Loads existing discovered wallets into memory to prevent duplicate writes."""
# # #     if not os.path.exists(FILE_DISCOVERED_WALLETS):
# # #         return set()
# # #     try:
# # #         with open(FILE_DISCOVERED_WALLETS, "r", encoding="utf-8") as f:
# # #             return set(line.strip().lower() for line in f if line.strip())
# # #     except Exception:
# # #         return set()

# # # class SeleniumScraperEngine:
# # #     def __init__(self):
# # #         self.driver = None
# # #         self.active_expiry_ts = 0
# # #         self.intercepted_urls = set()
# # #         self.consecutive_errors = 0
# # #         self.known_wallets = load_known_wallets()

# # #     def _close_driver(self):
# # #         if self.driver:
# # #             try:
# # #                 self.driver.quit()
# # #             except Exception:
# # #                 pass
# # #             self.driver = None

# # #     def _init_driver(self):
# # #         self._close_driver()
# # #         import undetected_chromedriver as uc
# # #         options = uc.ChromeOptions()
# # #         options.headless = True
# # #         options.add_argument("--disable-blink-features=AutomationControlled")
# # #         options.add_argument("--disable-popup-blocking")
# # #         options.add_argument("--start-maximized")
# # #         options.add_argument("--no-sandbox")
# # #         options.add_argument("--disable-dev-shm-usage")
# # #         options.set_capability("goog:loggingPrefs", {"performance": "ALL"})

# # #         try:
# # #             self.driver = uc.Chrome(options=options)
# # #         except Exception as e:
# # #             print(f"⚠️ UC Init fallback: {e}")
# # #             opts_fallback = uc.ChromeOptions()
# # #             opts_fallback.headless = True
# # #             opts_fallback.add_argument("--disable-blink-features=AutomationControlled")
# # #             opts_fallback.add_argument("--disable-popup-blocking")
# # #             opts_fallback.set_capability("goog:loggingPrefs", {"performance": "ALL"})
# # #             self.driver = uc.Chrome(options=opts_fallback)

# # #         try:
# # #             self.driver.set_page_load_timeout(10)
# # #             self.driver.set_script_timeout(5)
# # #         except Exception:
# # #             pass

# # #         print("🚀 Scraper Driver Initialized!")

# # #     def _click_activity_tab_if_present(self):
# # #         from selenium.webdriver.common.by import By
# # #         from selenium.webdriver.support.ui import WebDriverWait
# # #         from selenium.webdriver.support import expected_conditions as EC

# # #         try:
# # #             btn = WebDriverWait(self.driver, 3).until(
# # #                 EC.element_to_be_clickable((By.XPATH, "//*[contains(text(), 'Activity')]"))
# # #             )
# # #             btn.click()
# # #             print("👉 Clicked 'Activity' tab in DOM.")
# # #             time.sleep(0.5)
# # #         except Exception:
# # #             pass

# # #     def _scan_performance_logs(self):
# # #         try:
# # #             logs = self.driver.get_log("performance")
# # #             for entry in logs:
# # #                 try:
# # #                     log_obj = json.loads(entry["message"])
# # #                     message = log_obj.get("message", {})
# # #                     if message.get("method") == "Network.requestWillBeSent":
# # #                         req_url = message.get("params", {}).get("request", {}).get("url", "")
# # #                         if "https://future.news/fda/api/v1/market" in req_url:
# # #                             fixed_url = re.sub(r'limit=\d+', 'limit=100', req_url) if "limit=" in req_url else req_url + "&limit=100"
# # #                             self.intercepted_urls.add(fixed_url)
# # #                 except Exception:
# # #                     pass
# # #         except Exception:
# # #             pass

# # #     def run_forever(self):
# # #         print(f"🔥 Fast Wallet Scraper running. Writing unique wallets to '{FILE_DISCOVERED_WALLETS}'...")
# # #         while True:
# # #             try:
# # #                 if self.consecutive_errors >= 3 or not self.driver:
# # #                     self._init_driver()

# # #                 win_start_ts = get_ny_next_5m_expiry_ts()
# # #                 slug = f"btc-updown-5m-{win_start_ts}"
# # #                 event_page_url = f"https://future.news/event/{slug}"

# # #                 if win_start_ts != self.active_expiry_ts or not self.intercepted_urls:
# # #                     print(f"🌐 Navigating to event: {event_page_url}")
# # #                     self.driver.get(event_page_url)
# # #                     self.active_expiry_ts = win_start_ts
# # #                     self.intercepted_urls.clear()
# # #                     self._click_activity_tab_if_present()

# # #                 self._scan_performance_logs()

# # #                 if not self.intercepted_urls:
# # #                     self.intercepted_urls.add(f"https://future.news/fda/api/v1/market/activity?event_slug={slug}&limit=100")

# # #                 target_urls = list(self.intercepted_urls)

# # #                 script = """
# # #                 var urls = arguments[0];
# # #                 var callback = arguments[arguments.length - 1];

# # #                 Promise.all(urls.map(u => 
# # #                     fetch(u, {headers: {'accept': 'application/json, text/plain, */*'}})
# # #                         .then(r => r.json())
# # #                         .catch(e => ({error: e.toString()}))
# # #                 )).then(results => callback(results))
# # #                   .catch(err => callback([{error: err.toString()}]));
# # #                 """
# # #                 results = self.driver.execute_async_script(script, target_urls)

# # #                 if isinstance(results, list):
# # #                     for res in results:
# # #                         if not isinstance(res, dict) or 'error' in res:
# # #                             continue
                        
# # #                         data = res.get('data')
# # #                         activities = []
# # #                         if isinstance(data, list):
# # #                             activities = data
# # #                         elif isinstance(data, dict):
# # #                             activities = data.get('activities') or data.get('fills') or data.get('list') or []
# # #                         else:
# # #                             activities = res.get('activities') or res.get('fills') or res.get('data') or []

# # #                         for t in activities:
# # #                             if not isinstance(t, dict):
# # #                                 continue
# # #                             taker = t.get('taker') or t.get('address') or t.get('user') or t.get('user_address') or t.get('wallet') or t.get('proxy_wallet') or t.get('maker')
# # #                             if isinstance(taker, dict):
# # #                                 taker = taker.get('address') or taker.get('wallet') or taker.get('user_address')
                            
# # #                             if taker and isinstance(taker, str):
# # #                                 safe_append_wallet(taker, self.known_wallets)

# # #                 self.consecutive_errors = 0

# # #             except Exception as err:
# # #                 self.consecutive_errors += 1
# # #                 print(f"❌ Scraper loop error: {err} (Count: {self.consecutive_errors})")
# # #                 self.active_expiry_ts = 0
# # #                 self.intercepted_urls.clear()
# # #                 time.sleep(0.5)

# # # if __name__ == "__main__":
# # #     scraper = SeleniumScraperEngine()
# # #     try:
# # #         scraper.run_forever()
# # #     except KeyboardInterrupt:
# # #         print("\nStopping Selenium Scraper Process...")
# # #         scraper._close_driver()
# # #         sys.exit(0)


# # #!/usr/bin/env python3
# # """
# # POLYMARKET / FUTURE.NEWS FAST TAB-CYCLING WALLET SCRAPER
# # =========================================================
# #  - Tab-Cycling Engine: Opens a new tab, navigates to target event, closes previous tab.
# #  - Bulk Processing: Reads all intercepted XHR market payloads in a single pass.
# #  - Batch File Writes: Writes all newly discovered 0x... wallets at once.
# #  - Zero Sleep Delays: Maximum execution throughput into 'discovered_wallets.txt'.
# # """

# # import sys
# # import time
# # import json
# # import re
# # import os
# # from datetime import datetime, timezone

# # FILE_DISCOVERED_WALLETS = "discovered_wallets.txt"

# # def get_ny_next_5m_expiry_ts() -> int:
# #     """Calculates active 5M window start timestamp."""
# #     now_ts = int(time.time())
# #     return (now_ts // 300) * 300

# # def load_known_wallets() -> set:
# #     """Loads existing discovered wallets into memory to prevent duplicates."""
# #     if not os.path.exists(FILE_DISCOVERED_WALLETS):
# #         return set()
# #     try:
# #         with open(FILE_DISCOVERED_WALLETS, "r", encoding="utf-8") as f:
# #             return set(line.strip().lower() for line in f if line.strip())
# #     except Exception:
# #         return set()

# # def append_wallets_batch(new_wallets: list, known_set: set):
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

# # class FastTabCyclingScraper:
# #     def __init__(self):
# #         self.driver = None
# #         self.active_expiry_ts = 0
# #         self.intercepted_urls = set()
# #         self.consecutive_errors = 0
# #         self.known_wallets = load_known_wallets()

# #     def _close_driver(self):
# #         if self.driver:
# #             try:
# #                 self.driver.quit()
# #             except Exception:
# #                 pass
# #             self.driver = None

# #     def _init_driver(self):
# #         self._close_driver()
# #         import undetected_chromedriver as uc
# #         options = uc.ChromeOptions()
# #         options.headless = True
# #         options.add_argument("--disable-blink-features=AutomationControlled")
# #         options.add_argument("--disable-popup-blocking")
# #         options.add_argument("--start-maximized")
# #         options.add_argument("--no-sandbox")
# #         options.add_argument("--disable-dev-shm-usage")
# #         options.set_capability("goog:loggingPrefs", {"performance": "ALL"})

# #         try:
# #             self.driver = uc.Chrome(options=options)
# #         except Exception as e:
# #             print(f"⚠️ UC Init fallback: {e}")
# #             opts_fallback = uc.ChromeOptions()
# #             opts_fallback.headless = True
# #             opts_fallback.add_argument("--disable-blink-features=AutomationControlled")
# #             opts_fallback.add_argument("--disable-popup-blocking")
# #             opts_fallback.set_capability("goog:loggingPrefs", {"performance": "ALL"})
# #             self.driver = uc.Chrome(options=opts_fallback)

# #         try:
# #             self.driver.set_page_load_timeout(8)
# #             self.driver.set_script_timeout(4)
# #         except Exception:
# #             pass

# #         print("🚀 Undetected Chromedriver Fast Scraper Initialized!")

# #     def _cycle_to_new_tab_and_navigate(self, url: str):
# #         """Opens a new tab, switches to it, closes the old tab, and loads URL."""
# #         try:
# #             handles = self.driver.window_handles
# #             old_handle = self.driver.current_window_handle if handles else None

# #             # Open a new tab
# #             self.driver.execute_script("window.open('about:blank', '_blank');")
# #             new_handles = self.driver.window_handles

# #             # Switch to newly created tab
# #             for h in new_handles:
# #                 if h != old_handle:
# #                     self.driver.switch_to.window(h)
# #                     break

# #             # Close previous tab
# #             if old_handle and len(new_handles) > 1:
# #                 try:
# #                     self.driver.switch_to.window(old_handle)
# #                     self.driver.close()
# #                     # Switch back to active new tab
# #                     self.driver.switch_to.window(self.driver.window_handles[-1])
# #                 except Exception:
# #                     pass

# #             # Navigate to event page
# #             self.driver.get(url)
# #         except Exception as err:
# #             # Fallback direct get if tab cycling fails
# #             self.driver.get(url)

# #     def _click_activity_tab_if_present(self):
# #         from selenium.webdriver.common.by import By
# #         from selenium.webdriver.support.ui import WebDriverWait
# #         from selenium.webdriver.support import expected_conditions as EC

# #         try:
# #             btn = WebDriverWait(self.driver, 2).until(
# #                 EC.element_to_be_clickable((By.XPATH, "//*[contains(text(), 'Activity')]"))
# #             )
# #             btn.click()
# #             time.sleep(0.3)
# #         except Exception:
# #             pass

# #     def _scan_performance_logs(self):
# #         try:
# #             logs = self.driver.get_log("performance")
# #             for entry in logs:
# #                 try:
# #                     log_obj = json.loads(entry["message"])
# #                     message = log_obj.get("message", {})
# #                     if message.get("method") == "Network.requestWillBeSent":
# #                         req_url = message.get("params", {}).get("request", {}).get("url", "")
# #                         if "https://future.news/fda/api/v1/market" in req_url:
# #                             fixed_url = re.sub(r'limit=\d+', 'limit=100', req_url) if "limit=" in req_url else req_url + "&limit=100"
# #                             self.intercepted_urls.add(fixed_url)
# #                 except Exception:
# #                     pass
# #         except Exception:
# #             pass

# #     def run_forever(self):
# #         print(f"🔥 Fast Tab-Cycling Scraper running. Monitoring and appending to '{FILE_DISCOVERED_WALLETS}'...")
        
# #         while True:
# #             try:
# #                 if self.consecutive_errors >= 3 or not self.driver:
# #                     self._init_driver()

# #                 win_start_ts = get_ny_next_5m_expiry_ts()
# #                 slug = f"btc-updown-5m-{win_start_ts}"
# #                 event_page_url = f"https://future.news/event/{slug}"

# #                 # Always cycle tab for fresh traffic
# #                 self._cycle_to_new_tab_and_navigate(event_page_url)
# #                 self.active_expiry_ts = win_start_ts
# #                 self._click_activity_tab_if_present()
# #                 self._scan_performance_logs()

# #                 if not self.intercepted_urls:
# #                     self.intercepted_urls.add(f"https://future.news/fda/api/v1/market/activity?event_slug={slug}&limit=100")

# #                 target_urls = list(self.intercepted_urls)

# #                 # Execute JS fetch across all intercepted endpoints concurrently
# #                 script = """
# #                 var urls = arguments[0];
# #                 var callback = arguments[arguments.length - 1];

# #                 Promise.all(urls.map(u => 
# #                     fetch(u, {headers: {'accept': 'application/json, text/plain, */*'}})
# #                         .then(r => r.json())
# #                         .catch(e => ({error: e.toString()}))
# #                 )).then(results => callback(results))
# #                   .catch(err => callback([{error: err.toString()}]));
# #                 """
# #                 results = self.driver.execute_async_script(script, target_urls)

# #                 discovered_batch = []
# #                 if isinstance(results, list):
# #                     for res in results:
# #                         if not isinstance(res, dict) or 'error' in res:
# #                             continue

# #                         data = res.get('data')
# #                         activities = []
# #                         if isinstance(data, list):
# #                             activities = data
# #                         elif isinstance(data, dict):
# #                             activities = data.get('activities') or data.get('fills') or data.get('list') or []
# #                         else:
# #                             activities = res.get('activities') or res.get('fills') or res.get('data') or []

# #                         for t in activities:
# #                             if not isinstance(t, dict):
# #                                 continue
# #                             taker = t.get('taker') or t.get('address') or t.get('user') or t.get('user_address') or t.get('wallet') or t.get('proxy_wallet') or t.get('maker')
# #                             if isinstance(taker, dict):
# #                                 taker = taker.get('address') or taker.get('wallet') or taker.get('user_address')
                            
# #                             if taker and isinstance(taker, str):
# #                                 discovered_batch.append(taker)

# #                 # Batch write newly discovered unique addresses to file
# #                 added_count = append_wallets_batch(discovered_batch, self.known_wallets)
                
# #                 t_str = time.strftime('%H:%M:%S')
# #                 print(f"[{t_str}] ⚡ [BATCH CYCLE] Scanned {len(discovered_batch)} raw activities across {len(target_urls)} endpoints | Added +{added_count} NEW unique wallets (Total Disk: {len(self.known_wallets)})")

# #                 self.consecutive_errors = 0

# #             except Exception as err:
# #                 self.consecutive_errors += 1
# #                 print(f"❌ Scraper loop error: {err} (Count: {self.consecutive_errors})")
# #                 self.active_expiry_ts = 0
# #                 self.intercepted_urls.clear()
# #                 time.sleep(0.5)

# # if __name__ == "__main__":
# #     scraper = FastTabCyclingScraper()
# #     try:
# #         scraper.run_forever()
# #     except KeyboardInterrupt:
# #         print("\nStopping Fast Tab-Cycling Scraper...")
# #         scraper._close_driver()
# #         sys.exit(0)

# #!/usr/bin/env python3
# """
# POLYMARKET / FUTURE.NEWS WALLET SCRAPER WITH WINDOW TRACKING & 5S LOAD BUFFER
# ================================================================================
#  - Tracks exact 5M window transitions and prints slug timestamps & URLs.
#  - Tab-Cycling Engine: Opens a new tab, navigates to target event, closes old tab.
#  - 5-Second Load Buffer: Waits 5 seconds after page load for network logs to populate.
#  - Intercepts XHR market endpoints (/fda/api/v1/market?).
#  - Batch writes newly discovered 0x... wallets to 'discovered_wallets.txt'.
# """

# import sys
# import time
# import json
# import re
# import os
# from datetime import datetime, timezone

# FILE_DISCOVERED_WALLETS = "discovered_wallets.txt"

# def get_ny_next_5m_expiry_ts() -> int:
#     """Calculates active 5M window start timestamp."""
#     now_ts = int(time.time())
#     return (now_ts // 300) * 300

# def get_window_time_str(ts_sec: int) -> str:
#     """Calculates local and UTC time labels for active window."""
#     dt_loc = datetime.fromtimestamp(ts_sec)
#     dt_utc = datetime.fromtimestamp(ts_sec, tz=timezone.utc)
#     return f"{dt_loc.strftime('%H:%M')} Local ({dt_utc.strftime('%H:%M')} UTC)"

# def load_known_wallets() -> set:
#     """Loads existing discovered wallets into memory to prevent duplicates."""
#     if not os.path.exists(FILE_DISCOVERED_WALLETS):
#         return set()
#     try:
#         with open(FILE_DISCOVERED_WALLETS, "r", encoding="utf-8") as f:
#             return set(line.strip().lower() for line in f if line.strip())
#     except Exception:
#         return set()

# def append_wallets_batch(new_wallets: list, known_set: set) -> int:
#     """Appends a list of new unique wallet addresses to disk in a single file operation."""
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

# class FastTabCyclingScraper:
#     def __init__(self):
#         self.driver = None
#         self.current_window_ts = 0
#         self.intercepted_urls = set()
#         self.consecutive_errors = 0
#         self.known_wallets = load_known_wallets()

#     def _close_driver(self):
#         if self.driver:
#             try:
#                 self.driver.quit()
#             except Exception:
#                 pass
#             self.driver = None

#     def _init_driver(self):
#         self._close_driver()
#         import undetected_chromedriver as uc
#         options = uc.ChromeOptions()
#         options.headless = True
#         options.add_argument("--disable-blink-features=AutomationControlled")
#         options.add_argument("--disable-popup-blocking")
#         options.add_argument("--start-maximized")
#         options.add_argument("--no-sandbox")
#         options.add_argument("--disable-dev-shm-usage")
#         options.set_capability("goog:loggingPrefs", {"performance": "ALL"})

#         try:
#             self.driver = uc.Chrome(options=options)
#         except Exception as e:
#             print(f"⚠️ UC Init fallback: {e}")
#             opts_fallback = uc.ChromeOptions()
#             opts_fallback.headless = True
#             opts_fallback.add_argument("--disable-blink-features=AutomationControlled")
#             opts_fallback.add_argument("--disable-popup-blocking")
#             opts_fallback.set_capability("goog:loggingPrefs", {"performance": "ALL"})
#             self.driver = uc.Chrome(options=opts_fallback)

#         try:
#             self.driver.set_page_load_timeout(12)
#             self.driver.set_script_timeout(8)
#         except Exception:
#             pass

#         print("🚀 Undetected Chromedriver Scraper Initialized!")

#     def _cycle_to_new_tab_and_navigate(self, url: str):
#         """Opens a new tab, switches to it, closes the old tab, and loads URL."""
#         try:
#             handles = self.driver.window_handles
#             old_handle = self.driver.current_window_handle if handles else None

#             # Open new tab
#             self.driver.execute_script("window.open('about:blank', '_blank');")
#             new_handles = self.driver.window_handles

#             # Switch to new tab
#             for h in new_handles:
#                 if h != old_handle:
#                     self.driver.switch_to.window(h)
#                     break

#             # Close old tab
#             if old_handle and len(new_handles) > 1:
#                 try:
#                     self.driver.switch_to.window(old_handle)
#                     self.driver.close()
#                     self.driver.switch_to.window(self.driver.window_handles[-1])
#                 except Exception:
#                     pass

#             self.driver.get(url)
#         except Exception:
#             self.driver.get(url)

#     def _click_activity_tab_if_present(self):
#         from selenium.webdriver.common.by import By
#         from selenium.webdriver.support.ui import WebDriverWait
#         from selenium.webdriver.support import expected_conditions as EC

#         try:
#             btn = WebDriverWait(self.driver, 3).until(
#                 EC.element_to_be_clickable((By.XPATH, "//*[contains(text(), 'Activity')]"))
#             )
#             btn.click()
#             print(" 👉 Clicked 'Activity' tab in DOM.")
#         except Exception:
#             pass

#     def _scan_performance_logs(self):
#         try:
#             logs = self.driver.get_log("performance")
#             for entry in logs:
#                 try:
#                     log_obj = json.loads(entry["message"])
#                     message = log_obj.get("message", {})
#                     if message.get("method") == "Network.requestWillBeSent":
#                         req_url = message.get("params", {}).get("request", {}).get("url", "")
#                         if "https://future.news/fda/api/v1/market" in req_url:
#                             fixed_url = re.sub(r'limit=\d+', 'limit=100', req_url) if "limit=" in req_url else req_url + "&limit=100"
#                             self.intercepted_urls.add(fixed_url)
#                 except Exception:
#                     pass
#         except Exception:
#             pass

#     def run_forever(self):
#         print(f"🔥 Fast Tab-Cycling Scraper running. Monitoring and appending to '{FILE_DISCOVERED_WALLETS}'...")
        
#         while True:
#             try:
#                 if self.consecutive_errors >= 3 or not self.driver:
#                     self._init_driver()

#                 win_start_ts = get_ny_next_5m_expiry_ts()
#                 slug = f"btc-updown-5m-{win_start_ts}"
#                 event_page_url = f"https://future.news/event/{slug}"

#                 # WINDOW SWITCH DETECTED
#                 if win_start_ts != self.current_window_ts:
#                     self.current_window_ts = win_start_ts
#                     self.intercepted_urls.clear()
#                     t_str = time.strftime('%H:%M:%S')
#                     print(f"\n[{t_str}] ⏰ [WINDOW SWITCH DETECTED] Target Window: {get_window_time_str(win_start_ts)} | Slug TS: {win_start_ts}")
#                     print(f"[{t_str}] 🌐 Navigating to URL: {event_page_url}")

#                 # Always cycle tab for fresh traffic
#                 self._cycle_to_new_tab_and_navigate(event_page_url)
#                 self._click_activity_tab_if_present()

#                 # 5-SECOND SLEEP LOAD BUFFER (Mandatory for network traffic to populate)
#                 time.sleep(5.0)

#                 self._scan_performance_logs()

#                 if not self.intercepted_urls:
#                     fallback_url = f"https://future.news/fda/api/v1/market/activity?event_slug={slug}&limit=100"
#                     self.intercepted_urls.add(fallback_url)

#                 target_urls = list(self.intercepted_urls)

#                 # Execute JS fetch across all intercepted market endpoints concurrently
#                 script = """
#                 var urls = arguments[0];
#                 var callback = arguments[arguments.length - 1];

#                 Promise.all(urls.map(u => 
#                     fetch(u, {headers: {'accept': 'application/json, text/plain, */*'}})
#                         .then(r => r.json())
#                         .catch(e => ({error: e.toString()}))
#                 )).then(results => callback(results))
#                   .catch(err => callback([{error: err.toString()}]));
#                 """
#                 results = self.driver.execute_async_script(script, target_urls)

#                 discovered_batch = []
#                 if isinstance(results, list):
#                     for res in results:
#                         if not isinstance(res, dict) or 'error' in res:
#                             continue

#                         data = res.get('data')
#                         activities = []
#                         if isinstance(data, list):
#                             activities = data
#                         elif isinstance(data, dict):
#                             activities = data.get('activities') or data.get('fills') or data.get('list') or []
#                         else:
#                             activities = res.get('activities') or res.get('fills') or res.get('data') or []

#                         for t in activities:
#                             if not isinstance(t, dict):
#                                 continue
#                             taker = t.get('taker') or t.get('address') or t.get('user') or t.get('user_address') or t.get('wallet') or t.get('proxy_wallet') or t.get('maker')
#                             if isinstance(taker, dict):
#                                 taker = taker.get('address') or taker.get('wallet') or taker.get('user_address')
                            
#                             if taker and isinstance(taker, str):
#                                 discovered_batch.append(taker)

#                 # Batch write newly discovered unique addresses to file
#                 added_count = append_wallets_batch(discovered_batch, self.known_wallets)
                
#                 t_str = time.strftime('%H:%M:%S')
#                 print(f"[{t_str}] ⚡ [BATCH CYCLE] Window: {slug} | Scanned {len(discovered_batch)} raw activities across {len(target_urls)} endpoints | Added +{added_count} NEW unique wallets (Total Disk: {len(self.known_wallets)})")

#                 self.consecutive_errors = 0

#             except KeyboardInterrupt:
#                 raise
#             except Exception as err:
#                 self.consecutive_errors += 1
#                 print(f"❌ Scraper loop error: {err} (Count: {self.consecutive_errors})")
#                 self.current_window_ts = 0
#                 self.intercepted_urls.clear()
#                 time.sleep(1.0)

# if __name__ == "__main__":
#     scraper = FastTabCyclingScraper()
#     try:
#         scraper.run_forever()
#     except KeyboardInterrupt:
#         print("\nStopping Fast Scraper gracefully...")
#         try:
#             scraper._close_driver()
#         except Exception:
#             pass
#         sys.exit(0)


#!/usr/bin/env python3
"""
POLYMARKET / FUTURE.NEWS MULTI-ASSET FAST TAB-CYCLING WALLET SCRAPER
=====================================================================
 - Multi-Asset Coverage: Cycles across BTC, ETH, and XRP (5M & 15M markets).
 - Tab-Cycling Engine: Opens a new tab, navigates to target asset event, closes old tab.
 - 4-Second Load Buffer: Waits for network logs to populate per asset page.
 - Intercepts XHR market endpoints (/fda/api/v1/market?).
 - Batch writes newly discovered 0x... wallets to 'discovered_wallets.txt'.
"""

import sys
import time
import json
import re
import os
from datetime import datetime, timezone

FILE_DISCOVERED_WALLETS = "discovered_wallets.txt"

def get_5m_expiry_ts() -> int:
    """Calculates active 5M window start timestamp."""
    now_ts = int(time.time())
    return (now_ts // 300) * 300

def get_15m_expiry_ts() -> int:
    """Calculates active 15M window start timestamp."""
    now_ts = int(time.time())
    return (now_ts // 900) * 900

def get_window_time_str(ts_sec: int) -> str:
    dt_loc = datetime.fromtimestamp(ts_sec)
    dt_utc = datetime.fromtimestamp(ts_sec, tz=timezone.utc)
    return f"{dt_loc.strftime('%H:%M')} Local ({dt_utc.strftime('%H:%M')} UTC)"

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

class MultiAssetTabCyclingScraper:
    def __init__(self):
        self.driver = None
        self.intercepted_urls = set()
        self.consecutive_errors = 0
        self.known_wallets = load_known_wallets()

    def _close_driver(self):
        if self.driver:
            try:
                self.driver.quit()
            except Exception:
                pass
            self.driver = None

    def _init_driver(self):
        self._close_driver()
        import undetected_chromedriver as uc
        options = uc.ChromeOptions()
        options.headless = True
        options.add_argument("--disable-blink-features=AutomationControlled")
        options.add_argument("--disable-popup-blocking")
        options.add_argument("--start-maximized")
        options.add_argument("--no-sandbox")
        options.add_argument("--disable-dev-shm-usage")
        options.set_capability("goog:loggingPrefs", {"performance": "ALL"})

        try:
            self.driver = uc.Chrome(options=options)
        except Exception as e:
            print(f"⚠️ UC Init fallback: {e}")
            opts_fallback = uc.ChromeOptions()
            opts_fallback.headless = True
            opts_fallback.add_argument("--disable-blink-features=AutomationControlled")
            opts_fallback.add_argument("--disable-popup-blocking")
            opts_fallback.set_capability("goog:loggingPrefs", {"performance": "ALL"})
            self.driver = uc.Chrome(options=opts_fallback)

        try:
            self.driver.set_page_load_timeout(12)
            self.driver.set_script_timeout(8)
        except Exception:
            pass

        print("🚀 Undetected Chromedriver Multi-Asset Scraper Initialized!")

    def _cycle_to_new_tab_and_navigate(self, url: str):
        try:
            handles = self.driver.window_handles
            old_handle = self.driver.current_window_handle if handles else None

            self.driver.execute_script("window.open('about:blank', '_blank');")
            new_handles = self.driver.window_handles

            for h in new_handles:
                if h != old_handle:
                    self.driver.switch_to.window(h)
                    break

            if old_handle and len(new_handles) > 1:
                try:
                    self.driver.switch_to.window(old_handle)
                    self.driver.close()
                    self.driver.switch_to.window(self.driver.window_handles[-1])
                except Exception:
                    pass

            self.driver.get(url)
        except Exception:
            self.driver.get(url)

    def _click_activity_tab_if_present(self):
        from selenium.webdriver.common.by import By
        from selenium.webdriver.support.ui import WebDriverWait
        from selenium.webdriver.support import expected_conditions as EC

        try:
            btn = WebDriverWait(self.driver, 2.5).until(
                EC.element_to_be_clickable((By.XPATH, "//*[contains(text(), 'Activity')]"))
            )
            btn.click()
            time.sleep(0.3)
        except Exception:
            pass

    def _scan_performance_logs(self):
        try:
            logs = self.driver.get_log("performance")
            for entry in logs:
                try:
                    log_obj = json.loads(entry["message"])
                    message = log_obj.get("message", {})
                    if message.get("method") == "Network.requestWillBeSent":
                        req_url = message.get("params", {}).get("request", {}).get("url", "")
                        if "https://future.news/fda/api/v1/market" in req_url:
                            fixed_url = re.sub(r'limit=\d+', 'limit=100', req_url) if "limit=" in req_url else req_url + "&limit=100"
                            self.intercepted_urls.add(fixed_url)
                except Exception:
                    pass
        except Exception:
            pass

    def run_forever(self):
        print(f"🔥 Multi-Asset Scraper (BTC / ETH / XRP) running.")
        print(f"📁 Target File: '{FILE_DISCOVERED_WALLETS}' (Known Wallets: {len(self.known_wallets)})\n")

        while True:
            try:
                if self.consecutive_errors >= 3 or not self.driver:
                    self._init_driver()

                ts_5m = get_5m_expiry_ts()
                ts_15m = get_15m_expiry_ts()

                # Build active market targets across BTC, ETH, and XRP
                target_slugs = [
                    f"btc-updown-5m-{ts_5m}",
                    f"eth-updown-15m-{ts_15m}",
                    f"eth-updown-5m-{ts_5m}",
                    f"xrp-updown-15m-{ts_15m}",
                    f"xrp-updown-5m-{ts_5m}"
                ]

                for slug in target_slugs:
                    event_page_url = f"https://future.news/event/{slug}"
                    self.intercepted_urls.clear()

                    t_str = time.strftime('%H:%M:%S')
                    print(f"[{t_str}] 🌐 Scrape Target: {slug}")

                    self._cycle_to_new_tab_and_navigate(event_page_url)
                    self._click_activity_tab_if_present()

                    time.sleep(3.5)
                    self._scan_performance_logs()

                    if not self.intercepted_urls:
                        self.intercepted_urls.add(f"https://future.news/fda/api/v1/market/activity?event_slug={slug}&limit=100")

                    target_urls = list(self.intercepted_urls)

                    script = """
                    var urls = arguments[0];
                    var callback = arguments[arguments.length - 1];

                    Promise.all(urls.map(u => 
                        fetch(u, {headers: {'accept': 'application/json, text/plain, */*'}})
                            .then(r => r.json())
                            .catch(e => ({error: e.toString()}))
                    )).then(results => callback(results))
                      .catch(err => callback([{error: err.toString()}]));
                    """
                    results = self.driver.execute_async_script(script, target_urls)

                    discovered_batch = []
                    if isinstance(results, list):
                        for res in results:
                            if not isinstance(res, dict) or 'error' in res:
                                continue

                            data = res.get('data')
                            activities = []
                            if isinstance(data, list):
                                activities = data
                            elif isinstance(data, dict):
                                activities = data.get('activities') or data.get('fills') or data.get('list') or []
                            else:
                                activities = res.get('activities') or res.get('fills') or res.get('data') or []

                            for t in activities:
                                if not isinstance(t, dict):
                                    continue
                                taker = t.get('taker') or t.get('address') or t.get('user') or t.get('user_address') or t.get('wallet') or t.get('proxy_wallet') or t.get('maker')
                                if isinstance(taker, dict):
                                    taker = taker.get('address') or taker.get('wallet') or taker.get('user_address')
                                
                                if taker and isinstance(taker, str):
                                    discovered_batch.append(taker)

                    added_count = append_wallets_batch(discovered_batch, self.known_wallets)
                    print(f"[{t_str}] ⚡ [CYCLE COMPLETE] Slug: {slug} | Scanned {len(discovered_batch)} raw activities | Added +{added_count} NEW wallets (Total Disk: {len(self.known_wallets)})\n")

                self.consecutive_errors = 0

            except KeyboardInterrupt:
                raise
            except Exception as err:
                self.consecutive_errors += 1
                print(f"❌ Scraper loop error: {err} (Count: {self.consecutive_errors})")
                time.sleep(1.0)

if __name__ == "__main__":
    scraper = MultiAssetTabCyclingScraper()
    try:
        scraper.run_forever()
    except KeyboardInterrupt:
        print("\nStopping Multi-Asset Scraper gracefully...")
        try:
            scraper._close_driver()
        except Exception:
            pass
        sys.exit(0)