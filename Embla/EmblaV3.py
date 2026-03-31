import os
import time
import requests
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================
# Configuration
# =========================
BASE_URL = "https://api-ext.zluri.com/v2"
API_KEY = "EJjfCFseTPhrJLLN7sTpT5dm"  # <-- replace or set env var
HEADERS = {
    "api-key": API_KEY,
    "Accept": "application/json",
    "Content-Type": "application/json",
}

PAGE_SIZE = 100      # as requested
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0
MAX_WORKERS = 8      # concurrency for per-user calls

# =========================
# Helpers
# =========================
def _request_json(method: str, url: str, params: dict | None = None) -> dict:
    resp = requests.request(method, url, headers=HEADERS, params=params, timeout=60)
    try:
        resp.raise_for_status()
    except requests.HTTPError as e:
        try:
            msg = resp.json()
        except Exception:
            msg = resp.text
        raise RuntimeError(f"HTTP {resp.status_code} for {url} (params={params}): {msg}") from e
    try:
        return resp.json()
    except ValueError as e:
        raise RuntimeError(f"Non-JSON response from {url}") from e


def _exponential_backoff(retry_index: int) -> float:
    base = INITIAL_BACKOFF * (2 ** retry_index)
    return max(0.25, base * (0.8 + 0.4 * (time.time() % 1)))  # jitter


def _paged_fetch(url: str, base_params: dict | None = None) -> list[dict]:
    """
    Generic paginator for endpoints that use ?page=0..N and ?page_size=K.
    Continues until a page returns fewer than page_size items (or 0).
    Assumes the list of items is under 'data' (falls back to top-level list).
    Retries each page on transient failures.
    """
    results: list[dict] = []
    page = 0
    base_params = dict(base_params or {})
    while True:
        params = {**base_params, "page": page, "page_size": PAGE_SIZE}
        last_error = None
        for attempt in range(MAX_RETRIES):
            try:
                data = _request_json("POST", url, params=params)
                items = data.get("data") if isinstance(data, dict) else (data if isinstance(data, list) else [])
                if not isinstance(items, list):
                    items = []
                results.extend(items)
                # stop condition
                if len(items) < PAGE_SIZE:
                    return results
                break  # got a full page; move to next
            except Exception as e:
                last_error = e
                time.sleep(_exponential_backoff(attempt))
        else:
            # exhausted retries for this page
            raise last_error
        page += 1


# =========================
# API: Users (DataTable 1)
# =========================
def fetch_all_users() -> pd.DataFrame:
    print("Fetching of Users started")
    rows = _paged_fetch(f"{BASE_URL}/users", base_params={})
    if not rows:
        return pd.DataFrame(columns=["user_id"])
    df = pd.DataFrame(rows)
    print("Fetching of Users ended")
    # Normalize user_id key if necessary
    if "user_id" not in df.columns:
        for cand in ("id", "userId", "userID"):
            if cand in df.columns:
                df = df.rename(columns={cand: "user_id"})
                break
    #if "user_id" not in df.columns:
     #   raise KeyError("No 'user_id' field found in users response.")
    return df


# =========================
# API: Applications per user (DataTable 2)
# =========================
def fetch_all_apps_for_user(user_id: str) -> list[dict]:
    print("Fetching of user apps started")
    url = f"{BASE_URL}/users/{user_id}/applications"
    rows = _paged_fetch(url, base_params={})
    print("Fetching of user apps ended")
    # tag each with user_id
    for r in rows:
        r["user_id"] = user_id
    return rows


def build_apps_table(user_ids: list[str]) -> pd.DataFrame:
    all_rows: list[dict] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futs = {pool.submit(fetch_all_apps_for_user, uid): uid for uid in user_ids}
        for fut in as_completed(futs):
            uid = futs[fut]
            try:
                all_rows.extend(fut.result())
            except Exception as e:
                # Log and continue; you can choose to raise if you prefer hard failure
                print(f"[WARN] Failed to fetch apps for user_id={uid}: {e}")
    if not all_rows:
        return pd.DataFrame(columns=["user_id"])
    return pd.DataFrame(all_rows)


# =========================
# Merge & de-duplicate
# =========================
def merge_users_and_apps(df_users: pd.DataFrame, df_apps: pd.DataFrame, how: str = "left") -> pd.DataFrame:
    if df_users.empty:
        return df_users.copy()
    if "user_id" not in df_users.columns or "user_id" not in df_apps.columns:
        raise KeyError("'user_id' must be present in both DataFrames.")

    overlapping = [c for c in df_users.columns if c in df_apps.columns and c != "user_id"]
    if overlapping:
        merged = df_users.merge(df_apps, on="user_id", how=how, suffixes=("", "_app"))
        drop_cols = [f"{c}_app" for c in overlapping if f"{c}_app" in merged.columns]
        merged = merged.drop(columns=drop_cols)
    else:
        merged = df_users.merge(df_apps, on="user_id", how=how)
    return merged


# =========================
# Run
# =========================
if __name__ == "__main__":
    # 1) Users -> DataTable 1
    df_users = fetch_all_users()
    print(f"Users fetched: {len(df_users)}")

    # 2) Applications per user -> DataTable 2
   # user_ids = df_users["user_id"].dropna().astype(str).unique().tolist()
    #df_apps = build_apps_table(user_ids)
    #print(f"User-application rows fetched: {len(df_apps)}")

    # 3) Merge on user_id and remove duplicate columns
    #df_merged = merge_users_and_apps(df_users, df_apps, how="left")
    #print("Merged shape:", df_merged.shape)

    # (Optional) Save
    df_users.to_csv("datatable_users.csv", index=False)
    # df_apps.to_csv("datatable_apps.csv", index=False)
    #df_merged.to_csv("datatable_merged.csv", index=False)
