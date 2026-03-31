import os
import time
import math
import requests
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed

# =========================
# Configuration
# =========================
BASE_URL = "https://api-ext.zluri.com/v2"
API_KEY = os.getenv("api_key", "03dqgXN03DG4l3fD4UNpwPNJ")  # <-- replace or set env var
HEADERS = {
    "Authorization": f"Bearer {API_KEY}",
    "Accept": "application/json",
    "Content-Type": "application/json",
}

# Tune concurrency and retries for the per-user application calls
MAX_WORKERS = 8
MAX_RETRIES = 5
INITIAL_BACKOFF = 1.0  # seconds

# =========================
# Helpers
# =========================
def _request_json(method: str, url: str, params: dict | None = None) -> dict:
    """Make a request and return JSON with basic error handling."""
    resp = requests.request(method, url, headers=HEADERS, params=params, timeout=60)
    try:
        resp.raise_for_status()
    except requests.HTTPError as e:
        # Surface useful server message if available
        msg = ""
        try:
            msg = resp.json()
        except Exception:
            msg = resp.text
        raise RuntimeError(f"HTTP error {resp.status_code} for {url}: {msg}") from e
    try:
        return resp.json()
    except ValueError as e:
        raise RuntimeError(f"Non-JSON response from {url}") from e


def _iterate_pages(first_url: str, first_params: dict | None = None):
    """
    Generic paginator:
    - If the response contains a 'links.next' or top-level 'next', it follows that URL.
    - Otherwise, it yields the first page and stops (works for non-paginated endpoints).
    Adjust if your API uses different pagination semantics (e.g., page/per_page, cursors).
    """
    url = first_url
    params = dict(first_params or {})
    while True:
        data = _request_json("POST", url, params=params)
        yield data

        # Try common 'next' patterns
        next_url = None
        if isinstance(data, dict):
            # JSON:API style
            links = data.get("links") or {}
            next_url = links.get("next")
            # Top-level next
            if not next_url:
                next_url = data.get("next")

        if next_url:
            # When API returns absolute 'next' URL, follow it and clear params
            url, params = next_url, None
            continue

        # If no next link found, stop.
        break


def _exponential_backoff(retry_index: int) -> float:
    """Exponential backoff with jitter."""
    base = INITIAL_BACKOFF * (2 ** retry_index)
    # Light jitter (±20%)
    return max(0.25, base * (0.8 + 0.4 * (time.time() % 1)))


# =========================
# API: Users
# =========================
def fetch_all_users() -> pd.DataFrame:
    """
    Fetch all users from /v2/users into a DataFrame (DataTable 1).
    Expected shape:
      {
        "data": [ { "user_id": "...", ... }, ... ],
        "links": { "next": "..." }   # optional
      }
    """
    print("Fetching of users started")
    rows = []
    for page in _iterate_pages(f"{BASE_URL}/users"):
        # Assume list is under 'data' (adjust if your API differs)
        items = page.get("data") if isinstance(page, dict) else None
        if items is None:
            # Some APIs directly return a list
            items = page if isinstance(page, list) else []
        for it in items:
            rows.append(it)

    if not rows:
        return pd.DataFrame(columns=["user_id"])

    df = pd.DataFrame(rows)

    # Ensure user_id exists
    if "user_id" not in df.columns:
        # Fallback: try common fields
        for cand in ("id", "userId", "userID"):
            if cand in df.columns:
                df = df.rename(columns={cand: "user_id"})
                break
        if "user_id" not in df.columns:
            raise KeyError("No 'user_id' field found in users response.")

    return df


# =========================
# API: Applications per user
# =========================
def fetch_user_applications(user_id: str) -> list[dict]:
    """
    Fetch applications for one user:
      GET /v2/users/{user_id}/applications
    Returns a list of dicts; add 'user_id' to each record.
    Includes retry/backoff for transient errors (e.g., 429, 5xx).
    """
    url = f"{BASE_URL}/users/{user_id}/applications"
    last_error = None
    for attempt in range(MAX_RETRIES):
        try:
            data = _request_json("POST", url)
            items = data.get("data") if isinstance(data, dict) else None
            if items is None:
                items = data if isinstance(data, list) else []
            # Tag with user_id
            for it in items:
                it["user_id"] = user_id
            return items
        except Exception as e:
            last_error = e
            # Backoff on probable transient issues
            sleep_s = _exponential_backoff(attempt)
            time.sleep(sleep_s)
    # After retries, raise the last seen error
    raise last_error


def build_apps_table(user_ids: list[str]) -> pd.DataFrame:
    """
    For a list of user_ids, fetch apps and concatenate into DataTable 2 (df_apps).
    Uses a thread pool for speed; tune MAX_WORKERS as needed.
    """
    all_rows = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = {pool.submit(fetch_user_applications, uid): uid for uid in user_ids}
        for fut in as_completed(futures):
            uid = futures[fut]
            try:
                items = fut.result()
                all_rows.extend(items)
            except Exception as e:
                # Log or collect errors per user if needed; proceed with others
                print(f"[WARN] Failed to fetch applications for user_id={uid}: {e}")

    if not all_rows:
        return pd.DataFrame(columns=["user_id"])
    return pd.DataFrame(all_rows)


# =========================
# Merge & de-duplicate
# =========================
def merge_users_and_apps(df_users: pd.DataFrame, df_apps: pd.DataFrame, how: str = "left") -> pd.DataFrame:
    """
    Merge DataTable 1 (users) and DataTable 2 (apps) on 'user_id' and remove duplicate columns.
    - 'how' can be 'left' (keep all users), 'inner' (only users with apps), etc.
    - If both tables contain identical-named columns (besides 'user_id'), we keep the left (users) version.
    """
    if df_users.empty:
        return df_users.copy()

    # Ensure 'user_id' present
    for df, name in [(df_users, "df_users"), (df_apps, "df_apps")]:
        if "user_id" not in df.columns:
            raise KeyError(f"'user_id' not present in {name}")

    # Find collisions (besides the key)
    overlapping = [c for c in df_users.columns if c in df_apps.columns and c != "user_id"]

    if overlapping:
        # Merge with suffixes so we can drop the right-side duplicates cleanly
        merged = df_users.merge(df_apps, on="user_id", how=how, suffixes=("", "_app"))
        # Drop the duplicate (right-side) versions of overlapping columns
        drop_cols = [f"{c}_app" for c in overlapping if f"{c}_app" in merged.columns]
        merged = merged.drop(columns=drop_cols)
    else:
        # No collisions: simple merge
        merged = df_users.merge(df_apps, on="user_id", how=how)

    return merged


# =========================
# Run it
# =========================
if __name__ == "__main__":
    # 1) DataTable 1: Users
    print("Start the script")
    df_users = fetch_all_users()
    print(f"Users fetched: {len(df_users)}")
    # Optional: preview
    # print(df_users.head())

    # 2) DataTable 2: Applications for each user
    user_ids = df_users["user_id"].dropna().astype(str).unique().tolist()
    df_apps = build_apps_table(user_ids)
    print(f"User-application rows fetched: {len(df_apps)}")
    # Optional: preview
    # print(df_apps.head())

    # 3) Merge on user_id and remove duplicate columns
    df_merged = merge_users_and_apps(df_users, df_apps, how="left")

    # Done: you now have
    # - df_users  (DataTable 1)
    # - df_apps   (DataTable 2)
    # - df_merged (merged, deduped)
    print("Merged shape:", df_merged.shape)

    # If you want to save:
    # df_users.to_csv("datatable_users.csv", index=False)
    # df_apps.to_csv("datatable_apps.csv", index=False)
    df_merged.to_csv("UserAppListCost.csv", index=False)
