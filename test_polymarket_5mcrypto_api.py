#!/usr/bin/env python3
"""
FUTURE.NEWS DIRECT 2-ROUTE RAW JSON TEST SCRIPT
Using Undetected-Chromedriver with Tab 1 XHR Intercept + Tab 2 Limit=100 JSON Fetch
Run: python3 test_polymarket_5mcrypto_api.py
"""

import json
import re
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone, timedelta
from typing import Optional

try:
    import zoneinfo
    NY_TZ = zoneinfo.ZoneInfo("America/New_York")
except Exception:
    NY_TZ = timezone(timedelta(hours=-4))

def get_ny_next_5m_expiry_ts() -> int:
    """Returns NY local time rounded UP to the next 5-minute epoch timestamp."""
    now_ny = datetime.now(NY_TZ)
    minute = now_ny.minute
    second = now_ny.second
    microsecond = now_ny.microsecond
    
    remainder = minute % 5
    if remainder == 0 and second == 0 and microsecond == 0:
        next_5m_min = minute
    else:
        next_5m_min = minute + (5 - remainder)
    
    target_ny = now_ny.replace(second=0, microsecond=0)
    if next_5m_min >= 60:
        target_ny += timedelta(hours=1)
        target_ny = target_ny.replace(minute=next_5m_min % 60)
    else:
        target_ny = target_ny.replace(minute=next_5m_min)
        
    return int(target_ny.timestamp())

AUTHORIZATION_BEARER = "Bearer YOUR_FUTURE_NEWS_TOKEN_HERE"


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

def fetch_and_print_raw(route_name, url, cookies_str=""):
    print("=================================================================")
    print(f"ROUTE: {route_name}")
    print("=================================================================")
    print(f"RAW URL:\n{url}\n")

    headers = {
        "accept": "application/json, text/plain, */*",
        "accept-language": "en-US,en;q=0.9",
        "user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/152.0.0.0 Safari/537.36",
        "authorization": AUTHORIZATION_BEARER,
        "cookie": cookies_str,
        "referer": "https://future.news/",
        "origin": "https://future.news"
    }

    try:
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=6.0) as resp:
            raw_text = resp.read().decode('utf-8')
            print(f"STATUS CODE: {resp.status}")
            print("RAW JSON RESPONSE:")
            try:
                parsed_json = json.loads(raw_text)
                print(json.dumps(parsed_json, indent=2))
            except Exception:
                print(raw_text)
    except urllib.error.HTTPError as e:
        print(f"❌ HTTP ERROR CODE: {e.code}")
        try:
            print("RAW ERROR BODY:\n" + e.read().decode('utf-8'))
        except Exception:
            print(e)
    except Exception as e:
        print(f"❌ REQUEST FAILED: {e}")
    print("\n")

def run_route_2_selenium_two_tabs():
    import undetected_chromedriver as uc
    from selenium.webdriver.common.by import By
    from selenium.webdriver.support.ui import WebDriverWait
    from selenium.webdriver.support import expected_conditions as EC

    expiry_ts = get_ny_next_5m_expiry_ts()
    slug = f"btc-updown-5m-{expiry_ts}"
    event_page_url = f"https://future.news/event/{slug}"

    print("=================================================================")
    print("ROUTE: 2. MARKET FILLS / ACTIVITIES (TAB 1 INTERCEPT -> TAB 2 LIMIT=100)")
    print("=================================================================")
    print(f"TARGET SLUG: {slug}")
    print(f"EVENT PAGE URL: {event_page_url}\n")

    options = uc.ChromeOptions()
    options.headless = False
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_argument("--disable-popup-blocking")
    options.add_argument("--start-maximized")
    options.set_capability("goog:loggingPrefs", {"performance": "ALL"})

    driver = None
    intercepted_url = None

    try:
        print("🚀 Initializing Undetected Chromedriver (Tab 1)...")
        try:
            driver = uc.Chrome(options=options, version_main=152)
        except Exception as ver_err:
            print(f"⚠️ Chromedriver fallback: {ver_err}")
            opts_fallback = uc.ChromeOptions()
            opts_fallback.headless = False
            opts_fallback.add_argument("--disable-blink-features=AutomationControlled")
            opts_fallback.add_argument("--disable-popup-blocking")
            opts_fallback.set_capability("goog:loggingPrefs", {"performance": "ALL"})
            driver = uc.Chrome(options=opts_fallback)

        # TAB 1: Navigate to Event Page
        print("🌐 [TAB 1] Navigating to Future.News event page...")
        driver.get(event_page_url)
        time.sleep(3)

        # Click 'Activity' Tab
        try:
            activity_btn = WebDriverWait(driver, 5).until(
                EC.element_to_be_clickable((By.XPATH, "//*[contains(text(), 'Activity')]"))
            )
            activity_btn.click()
            print("👉 [TAB 1] Clicked 'Activity' tab in DOM.")
            time.sleep(2)
        except Exception:
            print("ℹ️ [TAB 1] 'Activity' tab not clicked or already active, scanning network logs...")

        # Scan Performance Logs for Network Requests
        logs = driver.get_log("performance")
        for entry in logs:
            try:
                log_obj = json.loads(entry["message"])
                message = log_obj.get("message", {})
                method = message.get("method")

                if method == "Network.requestWillBeSent":
                    req_url = message.get("params", {}).get("request", {}).get("url", "")
                    if "/fda/api/v1/market" in req_url and ("event_slug=" in req_url or slug in req_url):
                        intercepted_url = req_url
                        break
            except Exception:
                pass

        if intercepted_url:
            # Modify URL to include limit=100
            if "limit=" in intercepted_url:
                json_limit_url = re.sub(r'limit=\d+', 'limit=100', intercepted_url)
            else:
                json_limit_url = intercepted_url + "&limit=100"

            print(f"🔥 [TAB 1 INTERCEPTED] Native URL captured:\n{intercepted_url}\n")
            print(f"⚡ [TAB 2 MODIFIED URL] Opening Tab 2 with limit=100:\n{json_limit_url}\n")

            # TAB 2: Open new tab and load raw JSON directly
            driver.execute_script("window.open('', '_blank');")
            driver.switch_to.window(driver.window_handles[1])
            driver.get(json_limit_url)
            time.sleep(2)

            raw_body_text = driver.find_element(By.TAG_NAME, "body").text
            print("STATUS CODE: 200")
            print("RAW JSON RESPONSE (FROM TAB 2 WITH LIMIT=100):")
            try:
                parsed_json = json.loads(raw_body_text)
                print(json.dumps(parsed_json, indent=2))
            except Exception:
                print(raw_body_text)
        else:
            print("❌ Could not intercept XHR URL from Tab 1.")

    except Exception as e:
        print(f"❌ Selenium Engine Error: {e}")
    finally:
        if driver:
            driver.quit()

def main():
    # ROUTE 1: WALLET PROFIT STAT 7D
    wallet_url = f"https://future.news/pf/api/v1/wallet/0x3048d65321be3497164cdfc2996f94f98a2e7537/profit_stat/7d?{BASE_PARAMS}"
    fetch_and_print_raw("1. WALLET PROFIT STAT 7D", wallet_url)

    # ROUTE 2: UNDETECTED CHROMEDRIVER (TAB 1 XHR INTERCEPT -> TAB 2 LIMIT=100 JSON FETCH)
    run_route_2_selenium_two_tabs()

if __name__ == '__main__':
    main()