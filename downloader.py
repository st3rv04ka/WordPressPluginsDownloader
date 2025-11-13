#!/usr/bin/env python3

from __future__ import annotations

import argparse
import csv
import json
import random
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Dict, List, Tuple

import requests
from bs4 import BeautifulSoup
try:
    if sys.stdout.encoding and sys.stdout.encoding.lower() != "utf-8":
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except AttributeError:
    pass

BASE_URL = "https://wordpress.org/plugins"
DEFAULT_MAX_RETRIES = 10
REQUEST_DELAY = 2
_thread_local: Dict[str, requests.Session] = {}
_request_lock = threading.Lock()
_last_request_time = 0.0

def get_session() -> requests.Session:
    s = _thread_local.get("session")
    if s is None:
        s = requests.Session()
        _thread_local["session"] = s
    return s


def _retry_wait(retry_after: str | None, attempt: int, is_429: bool = False) -> float:
    if retry_after and retry_after.isdigit():
        return float(retry_after)
    if is_429:
        return min(60, (3 ** attempt) + random.uniform(1, 5))
    return min(30, (2 ** attempt) + random.random())


def _rate_limit_delay():
    global _last_request_time
    with _request_lock:
        now = time.time()
        elapsed = now - _last_request_time
        if elapsed < REQUEST_DELAY:
            time.sleep(REQUEST_DELAY - elapsed)
        _last_request_time = time.time()


def fetch(url: str, *, max_retries: int) -> str:
    _rate_limit_delay()
    
    for attempt in range(max_retries):
        try:
            r = get_session().get(url, timeout=30)
            if r.status_code == 429:
                if attempt < max_retries - 1:
                    wait_time = _retry_wait(r.headers.get("Retry-After"), attempt, is_429=True)
                    print(f"[INFO] Rate limited (429), waiting {wait_time:.1f}s before retry {attempt + 1}/{max_retries} for {url}", file=sys.stderr)
                    time.sleep(wait_time)
                    continue
                else:
                    print(f"[WARN] Rate limited (429) after {max_retries} retries for {url}", file=sys.stderr)
                    r.raise_for_status()
            if 500 <= r.status_code < 600 and attempt < max_retries - 1:
                wait_time = _retry_wait(None, attempt, is_429=False)
                print(f"[INFO] Server error {r.status_code}, waiting {wait_time:.1f}s before retry {attempt + 1}/{max_retries}", file=sys.stderr)
                time.sleep(wait_time)
                continue
            r.raise_for_status()
            return r.text
        except requests.RequestException as e:
            if attempt == max_retries - 1:
                raise
            wait_time = _retry_wait(None, attempt, is_429=False)
            print(f"[INFO] Request error: {e}, waiting {wait_time:.1f}s before retry {attempt + 1}/{max_retries}", file=sys.stderr)
            time.sleep(wait_time)
    raise RuntimeError("unreachable")

def parse_search_page(html: str) -> List[Tuple[str, str, str, str]]:
    soup = BeautifulSoup(html, "html.parser")
    res = []
    for card in soup.select("div.plugin-card"):
        a = card.select_one("h3.entry-title a[href*='/plugins/']");  
        if not a: continue
        name = a.get_text(strip=True)
        slug = a["href"].rstrip("/").split("/plugins/")[-1]
        desc = card.select_one("div.entry-excerpt p")
        active = card.select_one("span.active-installs span")
        res.append((name, slug, desc.get_text(strip=True) if desc else "", active.get_text(strip=True) if active else ""))
    return res


def parse_total_pages(html: str) -> int:
    soup = BeautifulSoup(html, "html.parser")
    nav = soup.select_one("div.nav-links");  
    if not nav: return 1
    nums = [int(a.get_text()) for a in nav.select("a.page-numbers") if a.get_text().isdigit()]
    cur = nav.select_one("span.page-numbers.current")
    if cur and cur.get_text().isdigit(): nums.append(int(cur.get_text()))
    return max(nums) if nums else 1


def parse_plugin_page(html: str) -> Dict[str, str]:
    soup = BeautifulSoup(html, "html.parser")
    out = {"download_url": "", "long_description": ""}
    ld = soup.find("script", attrs={"type": "application/ld+json"})
    if ld and ld.string:
        try:
            j = json.loads(ld.string)[0] if ld.string.strip().startswith("[") else json.loads(ld.string)
            out["download_url"] = j.get("downloadUrl", "")
            out["long_description"] = j.get("description", "")
        except Exception: pass
    if not out["download_url"]:
        link = soup.find("a", href=re.compile(r"downloads\.wordpress\.org/plugin/.*\.zip"))
        if link: out["download_url"] = link["href"]
    return out

def download_zip(url: str, dest: Path, retries: int):
    dest.mkdir(parents=True, exist_ok=True)
    file = dest / url.split("/")[-1]
    if file.exists():
        return
    
    _rate_limit_delay()
    
    for attempt in range(retries):
        try:
            with get_session().get(url, stream=True, timeout=60) as r:
                if r.status_code == 429:
                    if attempt < retries - 1:
                        wait_time = _retry_wait(r.headers.get("Retry-After"), attempt, is_429=True)
                        print(f"[INFO] Download rate limited, waiting {wait_time:.1f}s before retry {attempt + 1}/{retries} for {url}", file=sys.stderr)
                        time.sleep(wait_time)
                        continue
                    else:
                        print(f"[WARN] Download failed after {retries} retries (429): {url}", file=sys.stderr)
                        return
                r.raise_for_status()
                with open(file, "wb") as f:
                    for chunk in r.iter_content(8192):
                        if chunk:
                            f.write(chunk)
                return
        except Exception as e:
            if attempt == retries - 1:
                print(f"[WARN] download failed {url}: {e}", file=sys.stderr)
            else:
                wait_time = _retry_wait(None, attempt, is_429=False)
                print(f"[INFO] Download error, waiting {wait_time:.1f}s before retry {attempt + 1}/{retries}", file=sys.stderr)
                time.sleep(wait_time)

def scrape_plugin(slug: str, meta: Tuple[str, str, str], dl: bool, ddir: Path, retries: int):
    name, desc, active = meta
    try:
        info = parse_plugin_page(fetch(f"{BASE_URL}/{slug}/", max_retries=retries))
        if dl and info["download_url"]: download_zip(info["download_url"], ddir, retries)
        return {"name": name, "slug": slug, "short_description": desc, "active_installs": active, **info}
    except Exception as e:
        print(f"[WARN] scrape {slug}: {e}", file=sys.stderr)
        return {"name": name, "slug": slug, "short_description": desc, "active_installs": active, "download_url": "", "long_description": ""}

def collect(query: str, retries: int):
    enc = requests.utils.quote(query)
    html1 = fetch(f"{BASE_URL}/search/{enc}/", max_retries=retries)
    pages = parse_total_pages(html1)
    data = parse_search_page(html1)
    print(f"[INFO] page 1/{pages}: {len(data)} items")
    for p in range(2, pages + 1):
        html = fetch(f"{BASE_URL}/search/{enc}/page/{p}/", max_retries=retries)
        chunk = parse_search_page(html); data.extend(chunk)
        print(f"[INFO] page {p}/{pages}: +{len(chunk)} (total {len(data)})")
    return data

def save(rows, path: Path):
    fields = ["name", "slug", "short_description", "active_installs", "download_url", "long_description"]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields); w.writeheader();
        for r in rows: w.writerow({k: r.get(k, "") for k in fields})

def main():
    ap = argparse.ArgumentParser("WP plugin scraper")
    ap.add_argument("-q", "--query", required=True)
    ap.add_argument("-o", "--output", default="plugins.csv")
    ap.add_argument("--download", action="store_true")
    ap.add_argument("--download-dir", default="downloads")
    ap.add_argument("--workers", type=int, default=5) 
    ap.add_argument("--max-retries", type=int, default=DEFAULT_MAX_RETRIES)
    args = ap.parse_args()

    meta = collect(args.query, args.max_retries)
    print(f"[INFO] total plugins: {len(meta)}")

    ddir = Path(args.download_dir)
    rows: List[Dict[str, str]] = []
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(scrape_plugin, slug, (name, desc, act), args.download, ddir, args.max_retries): slug for name, slug, desc, act in meta}
        for fut in as_completed(futures):
            rows.append(fut.result())
            if len(rows) % 20 == 0: print(f"[INFO] scraped {len(rows)}/{len(meta)}")

    save(rows, Path(args.output))
    print(f"[INFO] CSV saved → {args.output}")

if __name__ == "__main__":
    main()
