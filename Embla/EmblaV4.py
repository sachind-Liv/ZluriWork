from __future__ import annotations
import os, sys, time, json
import pandas as pd
from urllib.parse import urlparse, unquote
from typing import Any, Dict, List, Tuple, Optional
from dotenv import load_dotenv
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests


# ---------------------------
# Config
# ---------------------------

BASE_URL        = "https://api-ext.zluri.com/"
PAGE_SIZE       = 100
TIMEOUT         = 30

# Added per your request:
MAX_RETRIES     = 5
INITIAL_BACKOFF = 1.0
MAX_WORKERS     = 4 #cannot use 8 as we hit the API rate limits. Need to reduce to 4 or 2. 

load_dotenv()
#API_KEY = "EJjfCFseTPhrJLLN7sTpT5dm"  # <-- replace or set env var
API_KEY = os.getenv("ZLURI_API_KEY")
HEADERS = {
    "api-key": API_KEY,
    "Accept": "application/json",
    "Content-Type": "application/json",
}

# ---------------------------
# Backoff / HTTP
# ---------------------------

def _exponential_backoff(retry_index: int) -> float:
    base = INITIAL_BACKOFF * (2 ** retry_index)
    # jitter 0.8x..1.2x, with floor 0.25s
    return max(0.25, base * (0.8 + 0.4 * (time.time() % 1)))

def _request_json(method: str, url: str, params: dict | None = None) -> Dict[str, Any] | List[Any]:
    """
    JSON request with retries on 429/5xx and network errors,
    using exponential backoff with jitter.
    """
    last_err: Exception | None = None
    for attempt in range(MAX_RETRIES + 1):
        try:
            resp = requests.request(method, url, headers=HEADERS, params=params, timeout=TIMEOUT)
            if resp.status_code in (429, 502, 503, 504):
                raise requests.HTTPError(f"Transient HTTP {resp.status_code}", response=resp)
            resp.raise_for_status()
            if resp.content and resp.headers.get("Content-Type", "").lower().startswith("application/json"):
                return resp.json()
            return {}
        except requests.HTTPError as e:
            last_err = e
            status = getattr(e.response, "status_code", None)
            # retry only transient statuses
            if status in (429, 502, 503, 504) and attempt < MAX_RETRIES:
                time.sleep(_exponential_backoff(attempt))
                continue
            try:
                msg = e.response.json()
            except Exception:
                msg = (getattr(e.response, "text", "") or "")[:500]
            raise SystemExit(f"HTTP {status} for {url} (params={params}): {msg}") from e
        except requests.RequestException as e:
            last_err = e
            if attempt < MAX_RETRIES:
                time.sleep(_exponential_backoff(attempt))
                continue
            raise SystemExit(f"Request failed for {url} (params={params}): {e}") from e
    # should not reach here
    raise SystemExit(f"Request failed for {url}: {last_err}")

def _extract_rows(payload: Dict[str, Any] | List[Any]) -> List[Dict[str, Any]]:
    """Accepts: list OR dict with 'data'/'items'/'results'/'users'."""
    if isinstance(payload, list):
        return [r if isinstance(r, dict) else {"value": r} for r in payload]
    if isinstance(payload, dict):
        for key in ("data", "items", "results", "users"):
            val = payload.get(key)
            if isinstance(val, list):
                return [r if isinstance(r, dict) else {"value": r} for r in val]
        if payload:
            return [payload]
    return []

def _paged_get(path: str) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    page = 0
    while True:
        params = {"page": page, "page_size": PAGE_SIZE}
        url = f"{BASE_URL.rstrip('/')}/{path.lstrip('/')}"
        cake = unquote(urlparse(url).path) 
        if "/applications" in cake:
            params = {"page": page, "page_size": PAGE_SIZE, "app_authorization_status": "centrally managed"} 
       # print(f"({url}) is the URL being called with params {params}")
        payload = _request_json("POST", url, params=params)
        batch = _extract_rows(payload)
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < PAGE_SIZE:
            break
        page += 1
    return rows

# ---------------------------
# Flattening (LAST KEY rule)
# ---------------------------

Scalar = (str, int, float, bool)

def _is_scalar(x: Any) -> bool:
    return x is None or isinstance(x, Scalar)

def _stringify(x: Any) -> str:
    if x is None:
        return ""
    if isinstance(x, Scalar):
        return str(x)
    return json.dumps(x, ensure_ascii=False)

def _collect_records(obj: Any, path: Tuple[str, ...]) -> List[Tuple[Tuple[str, ...], str, str]]:
    """
    Produce (full_path, leaf_name, value_string) for one object.
    - dict: recurse keys
    - list (scalars): join into parent leaf
    - list (objects): flatten each element; aggregate same full_path with '|'
    - scalar: path[-1] is leaf
    """
    out: List[Tuple[Tuple[str, ...], str, str]] = []

    if isinstance(obj, dict):
        for k, v in obj.items():
            out.extend(_collect_records(v, path + (k,)))
        return out

    if isinstance(obj, list):
        if not obj:
            if path:
                out.append((path, path[-1], ""))  # empty list -> empty string
            return out
        if all(_is_scalar(e) for e in obj):
            joined = "|".join(_stringify(e) for e in obj if e is not None)
            if path:
                out.append((path, path[-1], joined))
            return out
        tmp: Dict[Tuple[str, ...], List[str]] = {}
        for e in obj:
            for full_path, leaf, val in _collect_records(e, path):
                if val == "":
                    continue
                tmp.setdefault(full_path, []).append(val)
        for full_path, vals in tmp.items():
            leaf = full_path[-1] if full_path else ""
            # dedupe while preserving order
            deduped = list(dict.fromkeys(vals))
            out.append((full_path, leaf, "|".join(deduped)))
        return out

    # scalar
    leaf = path[-1] if path else ""
    out.append((path, leaf, _stringify(obj)))
    return out

def _resolve_names(records: List[Tuple[Tuple[str, ...], str, str]]) -> Dict[str, str]:
    """
    Create {column_name: value} using LAST KEY as baseline.
    If duplicates, prefix with nearest parent: parent__leaf (and suffix if still clashes).
    """
    by_leaf: Dict[str, List[Tuple[Tuple[str, ...], str]]] = {}
    for full_path, leaf, val in records:
        if not leaf:
            continue
        by_leaf.setdefault(leaf, []).append((full_path, val))

    final: Dict[str, str] = {}
    for leaf, items in by_leaf.items():
        if len(items) == 1:
            final[leaf] = items[0][1]
            continue

        used: Dict[str, int] = {}
        for full_path, val in items:
            parents = list(full_path[:-1])
            candidate = leaf
            for i in range(1, len(parents) + 1):
                cand = f"{parents[-i]}__{leaf}"
                if cand not in used and cand not in final:
                    candidate = cand
                    break
                candidate = cand
            base = candidate
            idx = used.get(base, 0)
            if idx > 0:
                candidate = f"{base}__{idx+1}"
            used[base] = idx + 1
            while candidate in final:
                idx = used.get(base, 1) + 1
                used[base] = idx
                candidate = f"{base}__{idx}"
            final[candidate] = val
    return final

def flatten_lastkey_row(obj: Dict[str, Any]) -> Dict[str, Any]:
    return _resolve_names(_collect_records(obj, tuple()))

# ---------------------------
# Fetchers
# ---------------------------

def fetch_users_df() -> pd.DataFrame:
    print("Users Fetch started")
    rows = _paged_get("v2/users")
    print("Users Fetch Ended")
    flat_rows = [flatten_lastkey_row(r) for r in rows]
    return pd.DataFrame(flat_rows)

def _fetch_one_user_apps(uid: str) -> List[Dict[str, Any]]:
    rows = _paged_get(f"v2/users/{uid}/applications")
    out: List[Dict[str, Any]] = []
    for r in rows:
        r = dict(r)
        r["user_id"] = uid  # ensure we keep the join key
        out.append(flatten_lastkey_row(r))
    return out

def fetch_user_apps_df(user_ids: List[str]) -> pd.DataFrame:
    all_rows: List[Dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futs = {pool.submit(_fetch_one_user_apps, uid): uid for uid in user_ids}
        for idx, fut in enumerate(as_completed(futs), 1):
            uid = futs[fut]
            try:
                all_rows.extend(fut.result())
            except Exception as e:
                print(f"[WARN] apps fetch failed for user_id={uid}: {e}", file=sys.stderr)
            if idx % 25 == 0:
                print(f"  ...apps fetched for {idx}/{len(futs)} users")
    return pd.DataFrame(all_rows)

# ---------------------------
# Merge helpers
# ---------------------------

def detect_user_id_col(df: pd.DataFrame) -> Optional[str]:
    lows = {c.lower(): c for c in df.columns}
    for key in ("user_id", "id", "uid"):
        if key in lows:
            return lows[key]
    for c in df.columns:
        lc = c.lower()
        if lc.endswith("__id") or lc.endswith("_id"):
            return c
    return None

# ---------------------------
# Main
# ---------------------------

def main() -> int:
    if not API_KEY:
        print("ERROR: Missing environment variable ZLURI_API_KEY.\n"
              "Set it, then run: python Emblav3.py", file=sys.stderr)
        return 2

    print("[1/3] Fetching USERS ...")
    users_df = fetch_users_df()
    users_df.to_csv("users.csv", index=False, encoding="utf-8")
    print(f"    -> users.csv (rows={len(users_df)})")

    uid_col = detect_user_id_col(users_df)
    if not uid_col:
        print("ERROR: Couldn't detect a User ID column in users.csv (looked for id/user_id/uid).", file=sys.stderr)
        return 3

    user_ids = users_df[users_df["user_status"] == "active"][uid_col].dropna().astype(str).unique().tolist()
    print({len(user_ids)})
    if not user_ids:
        print("WARN: No user IDs found; skipping apps fetch.")
        apps_df = pd.DataFrame()
    else:
        print(f"[2/3] Fetching USER APPLICATIONS for {len(user_ids)} users (threads={MAX_WORKERS}) ...")
        apps_df = fetch_user_apps_df(user_ids)    
        apps_df.to_csv("user_applications.csv", index=False, encoding="utf-8")
        print(f"    -> user_applications.csv (rows={len(apps_df)})")

    print("[3/3] Merging on User ID ...")
    if apps_df.empty:
        merged_df = users_df.copy()
    else:
        right_key = "user_id" if "user_id" in apps_df.columns else detect_user_id_col(apps_df) or "user_id"
        merged_df = users_df.merge(apps_df, left_on=uid_col, right_on=right_key, how="left", suffixes=("_user", "_app"))

    merged_df.to_csv("users_with_applications.csv", index=False, encoding="utf-8")
    print(f"    -> users_with_applications.csv (rows={len(merged_df)})")
    column_mapping = {
    "User Name": "user_name",
    "User Email": "user_email",
    "Status": "user_status",
    "User Type": "user_account_type",
    "Reporting Manager": "user_reporting_manager_name",
    "Applications Used": "app_name",
    "Cost per Quantity": "cost_per_quantity",
    "License Assigned On": "license_assigned_on"
}
    final_df = merged_df[list(column_mapping.values())].rename(columns=column_mapping)
    final_df = final_df.sort_values(by=["Reporting Manager"], na_position="last")
    final_df.to_csv("FinalOutputData.csv", index=False, encoding="utf-8")
    print(f"    -> FinalOutputData.csv (rows={len(final_df)})")
    print("DONE.")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
