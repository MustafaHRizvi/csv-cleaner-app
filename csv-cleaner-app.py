import os, re, io, gc, json, tempfile, csv, sqlite3
import requests
import pandas as pd
import tldextract
import phonenumbers
import streamlit as st
from zipfile import ZipFile
from datetime import datetime, date, timedelta
from dotenv import load_dotenv

load_dotenv()

CHUNK_SIZE      = 50_000
TCPA_BASE_URL   = "https://api.tcpalitigatorlist.com"
TCPA_BACKUP_URL = "https://api101.tcpalitigatorlist.com"
TCPA_BATCH_SIZE = 3_000
TCPA_USER       = os.environ.get("TCPA_USER", "")
TCPA_PASS       = os.environ.get("TCPA_PASS", "")
ADMIN_PASSWORD  = os.environ.get("ADMIN_PASSWORD", "")

# DNC user accounts: JSON map of {"username": "password"} stored in env var
# e.g. DNC_USERS='{"muqsit":"pass1","sarah":"pass2"}'
def _load_dnc_users() -> dict:
    raw = os.environ.get("DNC_USERS", "")
    if not raw:
        return {}
    try:
        users = json.loads(raw)
        return {str(k).strip().lower(): str(v) for k, v in users.items()}
    except Exception:
        return {}

def dnc_check_login(username: str, password: str) -> bool:
    users = _load_dnc_users()
    return bool(users) and users.get(username.strip().lower()) == password

# TCPA cache SQLite DB on persistent disk (set TCPA_CACHE_DB env var on Render)
_SCRIPT_DIR_APP  = os.path.dirname(os.path.abspath(__file__))
TCPA_CACHE_DB    = os.environ.get("TCPA_CACHE_DB", os.path.join(_SCRIPT_DIR_APP, "tcpa_cache.db"))
TCPA_CACHE_TTL   = 60  # days — results older than this trigger a fresh API call

_SCRIPT_DIR      = os.path.dirname(os.path.abspath(__file__))
INTERNAL_DNC_DIR = os.environ.get("INTERNAL_DNC_DIR", os.path.join(_SCRIPT_DIR, "internal_dnc"))

# Google Drive file IDs for the three internal DNC files
DRIVE_FILE_IDS = {
    "Emails.csv":  os.environ.get("EMAILS_DRIVE_ID", ""),
    "Phones.csv":  os.environ.get("PHONES_DRIVE_ID", ""),
    "Domains.csv": os.environ.get("DOMAINS_DRIVE_ID", ""),
}

# Google Drive file ID for the TCPA cache DB
TCPA_CACHE_DRIVE_ID = os.environ.get("TCPA_CACHE_DRIVE_ID", "")

# Google Drive file ID for the DNC additions DB
DNC_ADDITIONS_DRIVE_ID = os.environ.get("DNC_ADDITIONS_DRIVE_ID", "12Gdlx_4ef4qNlDjFLJQjWE9hhhtKbLZ2")

# DNC additions SQLite DB (manual entries + audit trail)
DNC_ADDITIONS_DB = os.environ.get(
    "DNC_ADDITIONS_DB",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "dnc_additions.db")
)

# tcpa_dnc_status labels — match HubSpot property values
LABEL_INTERNAL_DNC = "internal_dnc"   # used for both internal DNC and uploaded suppression files


# ============================================================
# DNC ADDITIONS DB (SQLite — persistent disk)
# ============================================================
def _dnc_conn():
    con = sqlite3.connect(DNC_ADDITIONS_DB, check_same_thread=False)
    con.execute("""CREATE TABLE IF NOT EXISTS dnc_additions (
        id        INTEGER PRIMARY KEY AUTOINCREMENT,
        type      TEXT NOT NULL CHECK(type IN ('email','phone','domain')),
        value     TEXT NOT NULL,
        added_by  TEXT NOT NULL,
        added_at  TEXT NOT NULL,
        notes     TEXT DEFAULT ''
    )""")
    con.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_dnc_value ON dnc_additions(type, value)")
    return con

def dnc_add_entry(entry_type: str, value: str, added_by: str, notes: str = "") -> tuple[bool, str]:
    """Normalise and insert one entry. Returns (ok, message)."""
    normalise = {"email": normalize_suppression_email,
                 "phone": normalize_phone_e164,
                 "domain": clean_domain}[entry_type]
    normalised = normalise(value)
    if not normalised:
        return False, f"Could not parse a valid {entry_type} from: {value!r}"
    added_at = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
    try:
        con = _dnc_conn()
        con.execute(
            "INSERT INTO dnc_additions (type, value, added_by, added_at, notes) VALUES (?,?,?,?,?)",
            (entry_type, normalised, added_by.strip(), added_at, notes.strip())
        )
        con.commit(); con.close()
        return True, f"Added {entry_type}: `{normalised}`"
    except sqlite3.IntegrityError:
        return False, f"Already exists in DNC: `{normalised}`"
    except Exception as e:
        return False, str(e)

def dnc_load_additions() -> dict:
    """Return {emails, phones, domains} sets from the additions DB."""
    emails, phones, domains = set(), set(), set()
    if not os.path.exists(DNC_ADDITIONS_DB):
        return {"emails": emails, "phones": phones, "domains": domains}
    try:
        con = _dnc_conn()
        for row_type, value in con.execute("SELECT type, value FROM dnc_additions"):
            if row_type == "email":   emails.add(value)
            elif row_type == "phone": phones.add(value)
            elif row_type == "domain": domains.add(value)
        con.close()
    except Exception:
        pass
    return {"emails": emails, "phones": phones, "domains": domains}

def dnc_get_all_entries() -> pd.DataFrame:
    """Return full additions table as a DataFrame for display."""
    if not os.path.exists(DNC_ADDITIONS_DB):
        return pd.DataFrame(columns=["id","type","value","added_by","added_at","notes"])
    try:
        con = _dnc_conn()
        df = pd.read_sql("SELECT id, type, value, added_by, added_at, notes FROM dnc_additions ORDER BY id DESC", con)
        con.close()
        return df
    except Exception:
        return pd.DataFrame()

def dnc_get_counts() -> dict:
    """Return per-type counts without loading all rows."""
    result = {"email": 0, "phone": 0, "domain": 0}
    if not os.path.exists(DNC_ADDITIONS_DB):
        return result
    try:
        con = _dnc_conn()
        for t, n in con.execute("SELECT type, COUNT(*) FROM dnc_additions GROUP BY type"):
            result[t] = n
        con.close()
    except Exception:
        pass
    return result

def dnc_get_recent(entry_type: str | None = None, limit: int = 100) -> pd.DataFrame:
    """Return the most recent rows for display (never more than `limit`)."""
    if not os.path.exists(DNC_ADDITIONS_DB):
        return pd.DataFrame(columns=["id","type","value","added_by","added_at","notes"])
    try:
        con = _dnc_conn()
        where = f"WHERE type = '{entry_type}'" if entry_type else ""
        df = pd.read_sql(
            f"SELECT id, type, value, added_by, added_at, notes FROM dnc_additions {where} ORDER BY id DESC LIMIT {limit}",
            con
        )
        con.close()
        return df
    except Exception:
        return pd.DataFrame()

def dnc_migrate_csvs() -> tuple[int, list[str]]:
    """Import existing CSV entries into the additions DB (one-time migration)."""
    logs = []
    total = 0
    mapping = {
        "Emails.csv":  ("email",  "Email",  normalize_suppression_email),
        "Phones.csv":  ("phone",  "Phone",  normalize_phone_e164),
        "Domains.csv": ("domain", "Domain", clean_domain),
    }
    added_at = datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
    con = _dnc_conn()
    for filename, (entry_type, col_name, normalise) in mapping.items():
        path = os.path.join(INTERNAL_DNC_DIR, filename)
        if not os.path.exists(path):
            logs.append(f"⚠️ {filename} not found — skipped")
            continue
        df = pd.read_csv(path, dtype=str)
        col = col_name if col_name in df.columns else next(
            (c for c in df.columns if entry_type in c.lower()), None)
        if col is None:
            logs.append(f"⚠️ {filename}: no usable column — skipped")
            continue
        values = df[col].dropna().map(normalise).dropna().unique().tolist()
        inserted = 0
        for v in values:
            try:
                con.execute(
                    "INSERT OR IGNORE INTO dnc_additions (type, value, added_by, added_at, notes) VALUES (?,?,?,?,?)",
                    (entry_type, v, "csv_import", added_at, f"Migrated from {filename}")
                )
                inserted += con.execute("SELECT changes()").fetchone()[0]
            except Exception:
                pass
        con.commit()
        total += inserted
        logs.append(f"✅ {filename}: {inserted:,} new entries imported ({len(values):,} total in file)")
    con.close()
    return total, logs

def dnc_to_csv_bytes(entry_type: str | None = None) -> bytes:
    """Export additions DB (or one type) as CSV bytes."""
    con = _dnc_conn()
    if entry_type:
        df = pd.read_sql(
            "SELECT type, value, added_by, added_at, notes FROM dnc_additions WHERE type=? ORDER BY type, value",
            con, params=(entry_type,)
        )
    else:
        df = pd.read_sql(
            "SELECT type, value, added_by, added_at, notes FROM dnc_additions ORDER BY type, value",
            con
        )
    con.close()
    return df.to_csv(index=False).encode()

def db_as_bytes(path: str) -> bytes:
    """Read a SQLite DB file as raw bytes for download."""
    with open(path, "rb") as f:
        return f.read()


# ============================================================
# SAVE UPLOADED FILE TO DISK
# ============================================================
def save_uploaded_to_disk(uploaded_file):
    suffix = os.path.splitext(uploaded_file.name)[1] or ".csv"
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=suffix)
    tmp.write(uploaded_file.getbuffer())
    tmp_path = tmp.name
    tmp.close()
    return tmp_path


# ============================================================
# COLUMN FINDER
# ============================================================
def find_col(df, patterns):
    for col in df.columns:
        lc = col.lower()
        for p in patterns:
            if p in lc:
                return col
    return None


# ============================================================
# CLEANING HELPERS
# ============================================================
def clean_email(email):
    if pd.isna(email): return None
    e = str(email).strip().lower()
    return re.sub(r"\s+", "", e)

def clean_phone(phone):
    """Normalise a US phone to bare 10 digits. Used for TCPA cache lookups."""
    if pd.isna(phone): return None
    digits = re.sub(r"\D", "", str(phone))
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    return digits if len(digits) == 10 else None

def normalize_phone_e164(value: str, default_region: str = "US") -> str | None:
    """Parse any phone number and return E.164 (e.g. +17325551234, +447911123456).
    Strips leading apostrophe (Excel artifact). Used for DNC additions and suppression matching."""
    if not value:
        return None
    raw = str(value).strip().lstrip("'")
    try:
        parsed = phonenumbers.parse(raw, default_region)
        if phonenumbers.is_valid_number(parsed):
            return phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.E164)
    except phonenumbers.NumberParseException:
        pass
    return None

def clean_domain(value):
    if pd.isna(value): return None
    ext = tldextract.extract(str(value).strip().lower())
    if not ext.domain: return None
    return f"{ext.domain}.{ext.suffix}"

def normalize_suppression_email(e):
    if pd.isna(e): return None
    e = str(e).strip().lower()
    e = re.sub(r"[\"'\s]", "", e)
    e = re.sub(r"^email[:\-]*", "", e)
    return e


# ============================================================
# LOAD INTERNAL DNC (server-side folder)
# ============================================================
def load_internal_dnc():
    emails, phones, domains = set(), set(), set()
    logs = []

    mapping = {
        "Emails.csv":  ("Email",  "email",  normalize_suppression_email, emails),
        "Phones.csv":  ("Phone",  "phone",  normalize_phone_e164,        phones),
        "Domains.csv": ("Domain", "domain", clean_domain,                domains),
    }

    if not os.path.isdir(INTERNAL_DNC_DIR):
        logs.append(f"⚠️ Internal DNC folder not found at: {INTERNAL_DNC_DIR}")
        return {"emails": emails, "phones": phones, "domains": domains, "logs": logs}

    for filename, (preferred_col, fallback_hint, normalise, target_set) in mapping.items():
        path = os.path.join(INTERNAL_DNC_DIR, filename)
        if not os.path.exists(path):
            logs.append(f"⚠️ {filename} not found — skipping")
            continue
        try:
            df = pd.read_csv(path, dtype=str)
            col = preferred_col if preferred_col in df.columns else next(
                (c for c in df.columns if fallback_hint in c.lower()), None
            )
            if col is None:
                logs.append(f"⚠️ {filename}: no usable column found")
                continue
            values = df[col].dropna().map(normalise).dropna()
            target_set.update(values)
            logs.append(f"✅ Internal DNC / {filename}: {len(target_set):,} entries loaded")
        except Exception as exc:
            logs.append(f"⚠️ {filename} failed to load: {exc}")

    emails.discard(None)
    phones.discard(None)
    domains.discard(None)

    # Merge manual additions from SQLite DB
    additions = dnc_load_additions()
    emails.update(additions["emails"])
    phones.update(additions["phones"])
    domains.update(additions["domains"])
    if additions["emails"] or additions["phones"] or additions["domains"]:
        logs.append(
            f"✅ DNC additions DB: {len(additions['emails']):,} emails, "
            f"{len(additions['phones']):,} phones, {len(additions['domains']):,} domains"
        )

    return {"emails": emails, "phones": phones, "domains": domains, "logs": logs}


# ============================================================
# REFRESH INTERNAL DNC FROM GOOGLE DRIVE
# ============================================================
def _count_rows(path):
    """Return data row count (excluding header) or None if file doesn't exist."""
    if not os.path.exists(path):
        return None
    try:
        with open(path, "rb") as f:
            return sum(1 for _ in f) - 1  # subtract header
    except Exception:
        return None


def refresh_internal_dnc_from_drive():
    missing = [name for name, fid in DRIVE_FILE_IDS.items() if not fid]
    if missing:
        return False, [], f"Drive file IDs not configured for: {', '.join(missing)}"

    os.makedirs(INTERNAL_DNC_DIR, exist_ok=True)
    results = []  # list of dicts for the summary table
    error_msg = None

    for filename, file_id in DRIVE_FILE_IDS.items():
        url  = f"https://drive.google.com/uc?export=download&id={file_id}"
        dest = os.path.join(INTERNAL_DNC_DIR, filename)
        rows_before = _count_rows(dest)

        try:
            resp = requests.get(url, timeout=60, allow_redirects=True)
            resp.raise_for_status()
            if b"virus scan warning" in resp.content[:2000].lower():
                confirm_url = f"https://drive.google.com/uc?export=download&id={file_id}&confirm=t"
                resp = requests.get(confirm_url, timeout=60, allow_redirects=True)
                resp.raise_for_status()
            with open(dest, "wb") as f:
                f.write(resp.content)
            rows_after = _count_rows(dest)
            results.append({
                "File":         filename,
                "Rows Before":  rows_before if rows_before is not None else "—",
                "Rows After":   rows_after  if rows_after  is not None else "—",
                "Status":       "✅ Updated",
            })
        except Exception as exc:
            results.append({
                "File":        filename,
                "Rows Before": rows_before if rows_before is not None else "—",
                "Rows After":  "—",
                "Status":      f"⚠️ Failed: {exc}",
            })
            error_msg = str(exc)

    ok = error_msg is None
    return ok, results, error_msg


# ============================================================
# REFRESH TCPA CACHE DB FROM GOOGLE DRIVE
# ============================================================
def refresh_tcpa_cache_from_drive():
    if not TCPA_CACHE_DRIVE_ID:
        return False, "TCPA_CACHE_DRIVE_ID env var is not configured."
    os.makedirs(os.path.dirname(TCPA_CACHE_DB), exist_ok=True)
    size_before = os.path.getsize(TCPA_CACHE_DB) if os.path.exists(TCPA_CACHE_DB) else None
    try:
        import gdown
        gdown.download(id=TCPA_CACHE_DRIVE_ID, output=TCPA_CACHE_DB, quiet=True)
        size_after = os.path.getsize(TCPA_CACHE_DB)
        if size_after < 1024:
            return False, f"Download produced only {size_after} bytes — file may not be publicly shared."
        return True, (
            f"Downloaded {size_after / 1024 / 1024:.1f} MB → `{TCPA_CACHE_DB}`"
            + (f" (was {size_before / 1024 / 1024:.1f} MB)" if size_before else "")
        )
    except Exception as exc:
        return False, str(exc)


# ============================================================
# REFRESH DNC ADDITIONS DB FROM GOOGLE DRIVE
# ============================================================
def refresh_dnc_additions_from_drive():
    if not DNC_ADDITIONS_DRIVE_ID:
        return False, "DNC_ADDITIONS_DRIVE_ID env var is not configured."
    dir_path = os.path.dirname(DNC_ADDITIONS_DB)
    if dir_path:
        os.makedirs(dir_path, exist_ok=True)
    size_before = os.path.getsize(DNC_ADDITIONS_DB) if os.path.exists(DNC_ADDITIONS_DB) else None
    tmp_path = DNC_ADDITIONS_DB + ".downloading"
    try:
        import gdown
        gdown.download(id=DNC_ADDITIONS_DRIVE_ID, output=tmp_path, quiet=True)
        size_after = os.path.getsize(tmp_path)
        if size_after < 1024:
            os.remove(tmp_path)
            return False, f"Download produced only {size_after} bytes — check the file is shared as 'Anyone with the link'."
        os.replace(tmp_path, DNC_ADDITIONS_DB)
        return True, (
            f"Downloaded {size_after / 1024 / 1024:.1f} MB → `{DNC_ADDITIONS_DB}`"
            + (f" (was {size_before / 1024 / 1024:.1f} MB)" if size_before else "")
        )
    except Exception as exc:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        return False, str(exc)


# ============================================================
# LOAD SUPPRESSION DATA FROM UPLOADED FILES
# ============================================================
def load_suppression_data(files):
    emails, phones, domains = set(), set(), set()
    logs = []

    for f in files:
        fname = getattr(f, "name", str(f))
        tmp_path = None
        try:
            # Write to disk first so Streamlit's in-memory buffer can be freed
            tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".csv")
            tmp.write(f.getbuffer())
            tmp_path = tmp.name
            tmp.close()

            col_types = {}   # col_index -> "email" | "phone" | "domain"
            col_names = []
            row_count = 0

            with open(tmp_path, newline="", encoding="utf-8-sig", errors="replace") as fh:
                reader = csv.reader(fh)
                try:
                    header = next(reader)
                except StopIteration:
                    logs.append(f"⚠️ {fname}: empty file")
                    continue

                for i, col in enumerate(header):
                    lc = col.strip().lower()
                    if "email" in lc:
                        col_types[i] = "email"
                        col_names.append(col.strip())
                    elif "phone" in lc:
                        col_types[i] = "phone"
                        col_names.append(col.strip())
                    elif any(x in lc for x in ["domain", "website", "url"]):
                        col_types[i] = "domain"
                        col_names.append(col.strip())

                if not col_types:
                    logs.append(f"⚠️ {fname}: no usable columns found (columns: {header})")
                    continue

                for row in reader:
                    row_count += 1
                    for i, kind in col_types.items():
                        if i >= len(row):
                            continue
                        val = row[i].strip()
                        if not val:
                            continue
                        if kind == "email":
                            v = normalize_suppression_email(val)
                            if v: emails.add(v)
                        elif kind == "phone":
                            v = normalize_phone_e164(val)
                            if v: phones.add(v)
                        elif kind == "domain":
                            v = clean_domain(val)
                            if v: domains.add(v)

            logs.append(
                f"✅ {fname}: {row_count:,} rows, columns used: {', '.join(col_names)}"
            )
        except Exception as e:
            logs.append(f"⚠️ {fname} skipped: {e}")
        finally:
            if tmp_path:
                try: os.remove(tmp_path)
                except: pass

    return {"emails": emails, "phones": phones, "domains": domains, "logs": logs}


# ============================================================
# CLEAN ONE CHUNK — returns (clean_df, dnc_df)
# dnc_df has tcpa_dnc_status column set to label
# ============================================================
def clean_chunk(df, suppression, label):
    mask_keep = pd.Series(True, index=df.index)

    # ---- Email ----
    strict_email_col = find_col(df, ["email"])
    fallback_email_cols = [c for c in df.columns if "email" in c.lower()]
    email_cols = []
    if strict_email_col:
        email_cols.append(strict_email_col)
    for c in fallback_email_cols:
        if c not in email_cols:
            email_cols.append(c)

    for col in email_cols:
        cleaned = df[col].map(clean_email)
        mask_keep &= ~cleaned.isin(suppression["emails"])

    # ---- Phone ----
    for col in [c for c in df.columns if "phone" in c.lower()]:
        cleaned = df[col].map(normalize_phone_e164)
        mask_keep &= ~cleaned.isin(suppression["phones"])

    # ---- Domain ----
    for col in [c for c in df.columns if any(x in c.lower() for x in ["domain", "website", "url"])]:
        cleaned = df[col].map(clean_domain)
        mask_keep &= ~cleaned.isin(suppression["domains"])

    clean_df = df[mask_keep].copy()
    dnc_df   = df[~mask_keep].copy()
    if not dnc_df.empty:
        dnc_df["tcpa_dnc_status"] = label

    removed = (~mask_keep).sum()
    return clean_df, dnc_df, removed


# ============================================================
# MEMORY-SAFE THREE-PASS PROCESSOR
# ============================================================
def process_files(files_to_clean, internal_dnc, extra_suppression):
    summary, logs = [], []
    clean_paths         = {}   # name -> temp path for CLEAR file
    tcpa_internal_paths = {}   # name -> temp path for TCPA+Internal file
    dnc_paths           = {}   # name -> temp path for DNC file (federal/state/complainer)

    has_extra = bool(
        extra_suppression["emails"] or
        extra_suppression["phones"] or
        extra_suppression["domains"]
    )

    total_files   = len(files_to_clean)
    global_bar    = st.progress(0)
    global_status = st.empty()

    for file_index, uploaded in enumerate(files_to_clean, start=1):
        global_status.write(f"Processing {uploaded.name} ({file_index}/{total_files})")
        global_bar.progress(int((file_index - 1) / total_files * 100))

        source_path = save_uploaded_to_disk(uploaded)

        clean_tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".csv")
        clean_path = clean_tmp.name; clean_tmp.close()

        ti_tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".csv")
        ti_path = ti_tmp.name; ti_tmp.close()

        dnc_tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".csv")
        dnc_path = dnc_tmp.name; dnc_tmp.close()

        clean_first = ti_first = True
        rows_before = 0
        cols_found  = []
        rem_idnc = rem_sup = 0

        file_bar    = st.progress(0)
        file_status = st.empty()
        chunk_counter = 0

        try:
            for chunk in pd.read_csv(
                source_path, dtype=str, chunksize=CHUNK_SIZE,
                sep=",", engine="python", on_bad_lines="skip"
            ):
                chunk_counter += 1
                rows_before += len(chunk)

                for c in chunk.columns:
                    lc = c.lower()
                    if "email" in lc: cols_found.append(c)
                    if "phone" in lc: cols_found.append(c)
                    if any(x in lc for x in ["domain", "website", "url"]): cols_found.append(c)

                # Pass 1 — Internal DNC → TCPA+Internal file
                chunk, dnc1, r1 = clean_chunk(chunk, internal_dnc, LABEL_INTERNAL_DNC)
                rem_idnc += r1
                if not dnc1.empty:
                    dnc1.to_csv(ti_path, index=False, mode="a", header=ti_first)
                    ti_first = False

                # Pass 2 — uploaded suppression files → TCPA+Internal file
                if has_extra:
                    chunk, dnc2, r2 = clean_chunk(chunk, extra_suppression, LABEL_INTERNAL_DNC)
                    rem_sup += r2
                    if not dnc2.empty:
                        dnc2.to_csv(ti_path, index=False, mode="a", header=ti_first)
                        ti_first = False

                chunk.to_csv(clean_path, index=False, mode="a", header=clean_first)
                clean_first = False

                file_bar.progress(min(100, chunk_counter * 5))
                file_status.write(f"{uploaded.name}: processed {chunk_counter} chunks…")

                del chunk
                gc.collect()

            total_removed = rem_idnc + rem_sup
            rows_after    = rows_before - total_removed
            logs.append(f"✔ {uploaded.name}: {rem_idnc:,} internal DNC, {rem_sup:,} suppression list")

            summary.append({
                "File":                      uploaded.name,
                "Identified Columns":        ", ".join(sorted(set(cols_found))) or "None",
                "Rows Before":               rows_before,
                "Removed by Internal DNC":   rem_idnc,
                "Removed by Suppression":    rem_sup,
                "Removed by TCPA Litigator": 0,
                "Removed by DNC (API)":      0,
                "Total Removed":             total_removed,
                "Rows After":                rows_after,
            })
            clean_paths[uploaded.name]         = clean_path
            tcpa_internal_paths[uploaded.name] = ti_path
            dnc_paths[uploaded.name]           = dnc_path

        except Exception as e:
            logs.append(f"⚠️ {uploaded.name} failed: {e}")

        finally:
            try: os.remove(source_path)
            except: pass

    global_bar.progress(100)
    global_status.write("Cleaning complete.")
    return pd.DataFrame(summary), logs, clean_paths, tcpa_internal_paths, dnc_paths


# ============================================================
# TCPA API HELPERS
# ============================================================
def _tcpa_post(phones_batch, user, password, base_url):
    resp = requests.post(
        f"{base_url}/scrub/phones/",
        auth=(user, password),
        data={"phones": json.dumps(phones_batch), "type": "all", "small_list": True},
        timeout=120,
    )
    resp.raise_for_status()
    data = resp.json()
    if isinstance(data, list):
        return {item["phone_number"]: item for item in data}
    if isinstance(data, dict) and "results" in data:
        return {item["phone_number"]: item for item in data["results"]}
    return {}

def scrub_tcpa_batch(phones_batch, user, password):
    try:
        return _tcpa_post(phones_batch, user, password, TCPA_BASE_URL)
    except Exception:
        return _tcpa_post(phones_batch, user, password, TCPA_BACKUP_URL)

# ============================================================
# TCPA CACHE (SQLite on persistent disk)
# ============================================================
def _cache_conn():
    """Open a connection to the SQLite cache, creating the table if needed."""
    con = sqlite3.connect(TCPA_CACHE_DB, check_same_thread=False)
    con.execute("""CREATE TABLE IF NOT EXISTS tcpa_cache (
        phone TEXT PRIMARY KEY,
        tcpa_dnc_status TEXT NOT NULL,
        checked_date TEXT NOT NULL
    )""")
    con.execute("CREATE INDEX IF NOT EXISTS idx_checked_date ON tcpa_cache(checked_date)")
    return con

def cache_lookup(phones: list[str]) -> tuple[dict[str, str], list[str]]:
    """
    Returns (hits, misses).
    hits  = {phone: tcpa_dnc_status} for phones in cache with date <= TTL
    misses = phones not in cache or whose cached date is too old
    """
    if not os.path.exists(TCPA_CACHE_DB) or not phones:
        return {}, list(phones)

    cutoff = (date.today() - timedelta(days=TCPA_CACHE_TTL)).isoformat()
    hits, misses = {}, []
    try:
        con = _cache_conn()
        # Query in batches to stay within SQLite parameter limit
        BATCH = 900
        results = {}
        for i in range(0, len(phones), BATCH):
            chunk = phones[i:i+BATCH]
            placeholders = ",".join("?" * len(chunk))
            rows = con.execute(
                f"SELECT phone, tcpa_dnc_status, checked_date FROM tcpa_cache "
                f"WHERE phone IN ({placeholders})",
                chunk
            ).fetchall()
            for phone, status, checked_date in rows:
                results[phone] = (status, checked_date)
        con.close()

        for p in phones:
            if p in results:
                status, checked_date = results[p]
                if checked_date >= cutoff:
                    hits[p] = status
                else:
                    misses.append(p)
            else:
                misses.append(p)
    except Exception:
        misses = list(phones)
    return hits, misses

def cache_write(entries: dict[str, str]):
    """Write {phone: tcpa_dnc_status} to cache with today's date."""
    if not entries:
        return
    today = date.today().isoformat()
    rows = [(p, s, today) for p, s in entries.items()]
    try:
        con = _cache_conn()
        con.executemany(
            "INSERT OR REPLACE INTO tcpa_cache VALUES (?,?,?)", rows
        )
        con.commit()
        con.close()
    except Exception:
        pass

def cache_stats() -> dict:
    """Return row count and date range from the cache DB."""
    if not os.path.exists(TCPA_CACHE_DB):
        return {"exists": False}
    try:
        con = _cache_conn()
        total, = con.execute("SELECT COUNT(*) FROM tcpa_cache").fetchone()
        min_date, max_date = con.execute(
            "SELECT MIN(checked_date), MAX(checked_date) FROM tcpa_cache"
        ).fetchone()
        cutoff = (date.today() - timedelta(days=TCPA_CACHE_TTL)).isoformat()
        fresh, = con.execute(
            "SELECT COUNT(*) FROM tcpa_cache WHERE checked_date >= ?", (cutoff,)
        ).fetchone()
        con.close()
        return {"exists": True, "total": total, "fresh": fresh,
                "min_date": min_date, "max_date": max_date}
    except Exception as e:
        return {"exists": True, "error": str(e)}


def collect_phones_from_files(clean_paths):
    all_phones: set[str] = set()
    for path in clean_paths.values():
        try:
            for chunk in pd.read_csv(path, dtype=str, chunksize=CHUNK_SIZE,
                                     engine="python", on_bad_lines="skip"):
                for col in [c for c in chunk.columns if "phone" in c.lower()]:
                    all_phones.update(chunk[col].dropna().map(clean_phone).dropna())
        except Exception:
            pass
    all_phones.discard(None)
    all_phones.discard("")
    return all_phones


def tcpa_scrub_cleaned_files(clean_paths, tcpa_internal_paths, dnc_paths, summary_df, user, password):
    st.info("Collecting phone numbers from cleaned files…")
    all_phones = collect_phones_from_files(clean_paths)
    phone_list = list(all_phones)
    st.write(f"  {len(phone_list):,} unique phone numbers to scrub")

    # ── Cache lookup ──────────────────────────────────────────────────────────
    cache_hits, api_phones = cache_lookup(phone_list)
    st.write(f"  {len(cache_hits):,} served from cache · {len(api_phones):,} need API call")

    # phone -> tcpa_dnc_status — seed with cache hits (non-clear only)
    phone_status: dict[str, str] = {
        p: s for p, s in cache_hits.items() if s != "clear"
    }

    # ── API for cache misses ──────────────────────────────────────────────────
    new_cache_entries: dict[str, str] = {}
    total_batches = max(1, (len(api_phones) + TCPA_BATCH_SIZE - 1) // TCPA_BATCH_SIZE)
    tcpa_bar    = st.progress(0)
    tcpa_status = st.empty()

    for i, start in enumerate(range(0, len(api_phones), TCPA_BATCH_SIZE), 1):
        batch = api_phones[start : start + TCPA_BATCH_SIZE]
        tcpa_status.write(f"TCPA API: batch {i}/{total_batches} ({len(batch)} numbers)…")
        try:
            results = scrub_tcpa_batch(batch, user, password)
            for phone, result in results.items():
                if str(result.get("clean", "1")) == "0":
                    status_array = result.get("status_array") or []
                    if status_array:
                        mapping = {
                            "federal_dnc":  "federal_dnc",
                            "state_dnc":    "state_dnc",
                            "tcpa":         "tcpa_litigator",
                            "complainers":  "complainer",
                            "complainer":   "complainer",
                        }
                        vals = [mapping[v] for v in status_array if v in mapping]
                    else:
                        vals = []
                        if result.get("on_federal_dnc") == "Y": vals.append("federal_dnc")
                        if result.get("on_state_dnc")   == "Y": vals.append("state_dnc")
                        if result.get("on_tcpa")         == "Y": vals.append("tcpa_litigator")
                        if result.get("on_complainers")  == "Y": vals.append("complainer")
                    status = ";".join(vals) if vals else "federal_dnc"
                    phone_status[phone] = status
                    new_cache_entries[phone] = status
                else:
                    new_cache_entries[phone] = "clear"
        except Exception as exc:
            st.warning(f"Batch {i} failed: {exc}")
        tcpa_bar.progress(int(i / total_batches * 100))

    tcpa_bar.progress(100)

    # Write new API results to cache
    if new_cache_entries:
        cache_write(new_cache_entries)
        st.write(f"  {len(new_cache_entries):,} results written to cache")

    flagged_phones = set(phone_status.keys())
    st.write(f"  {len(flagged_phones):,} phone numbers flagged by TCPA")

    if not flagged_phones:
        st.write("  No TCPA-flagged numbers — no rows removed.")
        return summary_df

    for name in list(clean_paths.keys()):
        clean_path = clean_paths[name]
        ti_path    = tcpa_internal_paths[name]
        dnc_path   = dnc_paths[name]

        new_clean_tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".csv")
        new_clean_path = new_clean_tmp.name; new_clean_tmp.close()

        clean_first  = True
        ti_has_rows  = os.path.exists(ti_path)  and os.path.getsize(ti_path)  > 0
        dnc_has_rows = os.path.exists(dnc_path) and os.path.getsize(dnc_path) > 0
        rem_litigator = rem_dnc_api = 0

        try:
            for chunk in pd.read_csv(clean_path, dtype=str, chunksize=CHUNK_SIZE,
                                     engine="python", on_bad_lines="skip"):
                phone_cols = [c for c in chunk.columns if "phone" in c.lower()]
                mask_flag     = pd.Series(False, index=chunk.index)
                matched_phone = pd.Series("",    index=chunk.index)
                for col in phone_cols:
                    cleaned = chunk[col].map(clean_phone)
                    hits = cleaned.isin(flagged_phones)
                    mask_flag    |= hits
                    matched_phone = matched_phone.where(
                        matched_phone != "", cleaned.where(hits, "")
                    )

                flagged_chunk = chunk[mask_flag].copy()
                if not flagged_chunk.empty:
                    flagged_chunk["tcpa_dnc_status"] = (
                        matched_phone[mask_flag].map(
                            lambda p: phone_status.get(p, "federal_dnc")
                        )
                    )
                    # Split: tcpa_litigator → TCPA+Internal; everything else → DNC
                    mask_litigator = flagged_chunk["tcpa_dnc_status"].str.contains(
                        "tcpa_litigator", na=False
                    )
                    ti_chunk  = flagged_chunk[mask_litigator]
                    dnc_chunk = flagged_chunk[~mask_litigator]

                    if not ti_chunk.empty:
                        ti_chunk.to_csv(ti_path, index=False, mode="a", header=not ti_has_rows)
                        ti_has_rows = True
                        rem_litigator += len(ti_chunk)

                    if not dnc_chunk.empty:
                        dnc_chunk.to_csv(dnc_path, index=False, mode="a", header=not dnc_has_rows)
                        dnc_has_rows = True
                        rem_dnc_api += len(dnc_chunk)

                clean_chunk_out = chunk[~mask_flag]
                clean_chunk_out.to_csv(new_clean_path, index=False, mode="a", header=clean_first)
                clean_first = False

                del chunk
                gc.collect()

            os.remove(clean_path)
            clean_paths[name] = new_clean_path

            tcpa_removed = rem_litigator + rem_dnc_api
            mask = summary_df["File"] == name
            summary_df.loc[mask, "Removed by TCPA Litigator"] = rem_litigator
            summary_df.loc[mask, "Removed by DNC (API)"]      = rem_dnc_api
            summary_df.loc[mask, "Total Removed"]             += tcpa_removed
            summary_df.loc[mask, "Rows After"]                -= tcpa_removed

            st.write(
                f"  ✔ {name}: {rem_litigator:,} TCPA litigator, "
                f"{rem_dnc_api:,} DNC (federal/state/complainer)"
            )

        except Exception as exc:
            st.warning(f"  ⚠️ {name} TCPA pass failed: {exc}")
            try: os.remove(new_clean_path)
            except: pass

    return summary_df


# ============================================================
# STREAMLIT UI
# ============================================================
st.set_page_config(page_title="CSV Cleaner", layout="wide")

st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');

/* ── Tokens: light ── */
:root {
    --bg:          #f8f9fb;
    --surface:     #ffffff;
    --border:      #e2e8f0;
    --border-input:#cbd5e1;
    --text-primary:#0f172a;
    --text-secondary:#475569;
    --text-muted:  #94a3b8;
    --accent:      #2563eb;
    --accent-hover:#1d4ed8;
    --accent-dark: #1e40af;
    --btn-dark-bg: #1e293b;
    --btn-dark-hover:#334155;
}

/* ── Tokens: dark (system) ── */
@media (prefers-color-scheme: dark) {
    :root:not([data-theme="light"]) {
        --bg:          #0f1117;
        --surface:     #1a1d27;
        --border:      #2d3348;
        --border-input:#3d4460;
        --text-primary:#f1f5f9;
        --text-secondary:#94a3b8;
        --text-muted:  #64748b;
        --btn-dark-bg: #2d3348;
        --btn-dark-hover:#3d4460;
    }
}

/* ── Tokens: explicit dark ── */
:root[data-theme="dark"] {
    --bg:          #0f1117;
    --surface:     #1a1d27;
    --border:      #2d3348;
    --border-input:#3d4460;
    --text-primary:#f1f5f9;
    --text-secondary:#94a3b8;
    --text-muted:  #64748b;
    --btn-dark-bg: #2d3348;
    --btn-dark-hover:#3d4460;
}

html, body, [class*="css"] {
    font-family: 'Inter', sans-serif;
}

.stApp {
    background-color: var(--bg) !important;
}

#MainMenu, footer, header { visibility: hidden; }

/* ── Typography ── */
h1, h2, h3 {
    color: var(--text-primary) !important;
    font-weight: 700 !important;
    letter-spacing: -0.02em;
}
h2 { font-size: 1.35rem !important; font-weight: 700 !important; }
h3 { font-size: 1rem !important; font-weight: 600 !important; }
h4 {
    font-size: 0.72rem !important;
    font-weight: 600 !important;
    color: var(--text-secondary) !important;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    margin-top: 0.1rem !important;
    margin-bottom: 0.5rem !important;
}

/* ── Tabs ── */
.stTabs [data-baseweb="tab-list"] {
    gap: 0;
    border-bottom: 1px solid var(--border);
    background: transparent;
    padding-bottom: 0;
}
.stTabs [data-baseweb="tab"] {
    font-size: 0.84rem;
    font-weight: 500;
    color: var(--text-secondary);
    padding: 0.55rem 1.1rem;
    border-radius: 0;
    border-bottom: 2px solid transparent;
    margin-bottom: -1px;
    background: transparent !important;
    transition: color 0.1s;
}
.stTabs [aria-selected="true"] {
    color: var(--accent) !important;
    border-bottom: 2px solid var(--accent) !important;
    font-weight: 600;
}
.stTabs [data-baseweb="tab"]:hover {
    color: var(--accent) !important;
    background: transparent !important;
}
.stTabs [data-baseweb="tab-panel"] {
    padding-top: 1.5rem;
}

/* ── Buttons ── */
.stButton > button {
    background-color: var(--accent);
    color: #fff;
    font-weight: 500;
    font-size: 0.84rem;
    padding: 0.42rem 1rem;
    border-radius: 5px;
    border: none;
    transition: background 0.12s;
    letter-spacing: 0.01em;
}
.stButton > button:hover {
    background-color: var(--accent-hover) !important;
    color: #fff;
    border: none;
}
.stButton > button:active, .stButton > button:focus {
    background-color: var(--accent-dark) !important;
    color: #fff;
    border: none;
    box-shadow: none;
}

.stDownloadButton > button {
    background-color: var(--btn-dark-bg);
    color: var(--text-primary);
    font-weight: 500;
    font-size: 0.84rem;
    padding: 0.42rem 1rem;
    border-radius: 5px;
    border: 1px solid var(--border);
    transition: background 0.12s;
}
.stDownloadButton > button:hover {
    background-color: var(--btn-dark-hover) !important;
    color: var(--text-primary);
    border: 1px solid var(--border);
}

/* ── Inputs ── */
.stTextInput > div > div > input,
.stTextArea textarea {
    font-size: 0.875rem;
    border-radius: 5px;
    border: 1px solid var(--border-input) !important;
    background: var(--surface) !important;
    color: var(--text-primary) !important;
}
.stTextInput > div > div > input:focus,
.stTextArea textarea:focus {
    border-color: var(--accent) !important;
    box-shadow: 0 0 0 2px rgba(37,99,235,0.12) !important;
}

/* ── File uploader ── */
[data-testid="stFileUploader"] {
    background: var(--surface);
    border: 1.5px dashed var(--border-input);
    border-radius: 7px;
    padding: 0.75rem 1rem;
}
[data-testid="stFileUploader"]:hover {
    border-color: var(--accent);
}

/* ── Metrics ── */
[data-testid="stMetric"] {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 7px;
    padding: 0.85rem 1.1rem;
}
[data-testid="stMetricLabel"] {
    font-size: 0.72rem !important;
    font-weight: 600 !important;
    color: var(--text-secondary) !important;
    text-transform: uppercase;
    letter-spacing: 0.07em;
}
[data-testid="stMetricValue"] {
    font-size: 1.5rem !important;
    font-weight: 700 !important;
    color: var(--text-primary) !important;
}
[data-testid="stMetricDelta"] { display: none; }

/* ── Alerts ── */
.stAlert {
    border-radius: 5px;
    font-size: 0.875rem;
}

/* ── Dataframe ── */
[data-testid="stDataFrame"] {
    border-radius: 7px;
    border: 1px solid var(--border);
    overflow: hidden;
}

/* ── Divider ── */
hr {
    border-color: var(--border) !important;
    margin: 1.1rem 0 !important;
}

/* ── Captions ── */
.stCaption, small {
    color: var(--text-muted) !important;
    font-size: 0.8rem !important;
}

/* ── Checkbox ── */
.stCheckbox label {
    font-size: 0.875rem;
    color: var(--text-primary);
}

/* ── Password input eye icon color fix in dark ── */
[data-testid="stTextInputRootElement"] button svg { color: var(--text-secondary); }
</style>
""", unsafe_allow_html=True)

st.markdown("## CSV Cleaner")
st.caption("Upload, suppress, and TCPA-scrub contact lists.")

tab_clean, tab_dnc, tab_admin = st.tabs(["Clean Files", "DNC Manager", "Admin"])

# Deep-link to a tab via ?tab=clean / ?tab=dnc / ?tab=admin
_tab_param = st.query_params.get("tab", "").lower()
_tab_index = {"clean": 0, "dnc": 1, "admin": 2}.get(_tab_param, -1)
# Only fire the jump once per session so user interactions aren't overridden on rerun
if _tab_index >= 0 and not st.session_state.get("_tab_jumped"):
    st.session_state["_tab_jumped"] = True
    st.markdown(f"""
    <script>
    (function() {{
        var idx = {_tab_index};
        var attempts = 0;
        function tryClick() {{
            var tabs = window.parent.document.querySelectorAll('button[data-baseweb="tab"]');
            if (tabs.length > idx) {{ tabs[idx].click(); return; }}
            if (++attempts < 20) setTimeout(tryClick, 150);
        }}
        setTimeout(tryClick, 200);
    }})();
    </script>
    """, unsafe_allow_html=True)


# ════════════════════════════════════════════════════════════════
# TAB 1 — CLEAN FILES
# ════════════════════════════════════════════════════════════════
with tab_clean:
    st.markdown("#### Files to Clean")
    clean_files = st.file_uploader(
        "Upload one or more CSV files", type="csv", accept_multiple_files=True, label_visibility="collapsed"
    )

    st.markdown("#### Additional Suppression Files")
    st.caption("The internal DNC list is applied automatically. Upload extra suppression files here if needed.")
    sup_files = st.file_uploader(
        "Upload suppression CSV files", type="csv", accept_multiple_files=True, label_visibility="collapsed"
    )

    st.markdown("#### Options")
    enable_tcpa = st.checkbox("Scrub phone numbers against TCPA Litigator List", value=True)

    st.markdown("")
    if st.button("Run Cleaning", type="primary"):
        if not clean_files:
            st.error("Please upload at least one file to clean.")
        elif enable_tcpa and not (TCPA_USER and TCPA_PASS):
            st.error("TCPA credentials are not configured on the server. Contact the administrator.")
        else:
            start = datetime.now()

            st.info("Loading Internal DNC list…")
            internal_dnc = load_internal_dnc()
            for log in internal_dnc["logs"]:
                st.write(log)

            extra_suppression = {"emails": set(), "phones": set(), "domains": set(), "logs": []}
            if sup_files:
                st.info("Loading additional suppression files…")
                extra_suppression = load_suppression_data(sup_files)
                for log in extra_suppression["logs"]:
                    st.write(log)

            st.info("Running suppression passes…")
            summary_df, logs, clean_paths, tcpa_internal_paths, dnc_paths = process_files(
                clean_files, internal_dnc, extra_suppression
            )
            for log in logs:
                st.write(log)

            if enable_tcpa:
                st.info("Running TCPA phone scrub…")
                summary_df = tcpa_scrub_cleaned_files(
                    clean_paths, tcpa_internal_paths, dnc_paths, summary_df, TCPA_USER, TCPA_PASS
                )

            st.info("Preparing ZIP…")
            zip_buffer = io.BytesIO()
            with ZipFile(zip_buffer, "w") as zf:
                for name, path in clean_paths.items():
                    zf.write(path, arcname=f"CLEAR_{name}")
                for name, path in tcpa_internal_paths.items():
                    if os.path.exists(path) and os.path.getsize(path) > 0:
                        zf.write(path, arcname=f"TCPA+Internal_{name}")
                for name, path in dnc_paths.items():
                    if os.path.exists(path) and os.path.getsize(path) > 0:
                        zf.write(path, arcname=f"DNC_{name}")
                zf.writestr("_Cleaning_Summary.csv", summary_df.to_csv(index=False))
            zip_buffer.seek(0)

            for p in list(clean_paths.values()) + list(tcpa_internal_paths.values()) + list(dnc_paths.values()):
                try: os.remove(p)
                except: pass

            st.markdown("#### Summary")
            st.dataframe(summary_df, use_container_width=True, hide_index=True)

            st.download_button(
                "Download Cleaned Files (ZIP)",
                data=zip_buffer,
                file_name="Cleaned_Files.zip",
                mime="application/zip"
            )

            elapsed = (datetime.now() - start).total_seconds()
            st.success(f"Done in {elapsed:.1f}s")


# ════════════════════════════════════════════════════════════════
# TAB 2 — DNC MANAGER
# ════════════════════════════════════════════════════════════════
with tab_dnc:
    users_configured = bool(_load_dnc_users())

    if not users_configured:
        st.warning(
            "DNC user accounts are not configured. "
            "Set the `DNC_USERS` environment variable on Render as a JSON map, e.g. "
            '`{"muqsit":"pass123","sarah":"pass456"}`'
        )
    elif not st.session_state.get("dnc_user"):
        # ── Login form ───────────────────────────────────────────
        st.markdown("#### Sign in to DNC Manager")
        with st.form("dnc_login_form"):
            login_user = st.text_input("Username")
            login_pass = st.text_input("Password", type="password")
            login_btn  = st.form_submit_button("Sign in", type="primary")
        if login_btn:
            if dnc_check_login(login_user, login_pass):
                st.session_state["dnc_user"] = login_user.strip().lower()
                st.rerun()
            else:
                st.error("Incorrect username or password.")
    else:
        # ── Logged-in view ───────────────────────────────────────
        dnc_username = st.session_state["dnc_user"]
        col_title, col_logout = st.columns([6, 1])
        col_title.markdown("#### Add Entry")
        if col_logout.button("Sign out", key="dnc_logout"):
            del st.session_state["dnc_user"]
            st.rerun()

        st.caption(f"Signed in as **{dnc_username}**")

        with st.form("dnc_add_form", clear_on_submit=True):
            col_type, col_val = st.columns([1, 3])
            entry_type = col_type.selectbox("Type", ["email", "phone", "domain"], key="dnc_type")
            entry_val  = col_val.text_input("Value", placeholder="e.g. john@acme.com  ·  +17325551234  ·  spammydomain.com")
            notes      = st.text_input("Notes (optional)", placeholder="e.g. complaint received, unsubscribed")
            submitted  = st.form_submit_button("Add to DNC", type="primary")

        if submitted:
            if not entry_val.strip():
                st.warning("Enter a value.")
            else:
                ok, msg = dnc_add_entry(entry_type, entry_val.strip(), dnc_username, notes.strip())
                if ok:
                    st.success(msg)
                else:
                    st.error(msg)

        st.divider()
        st.markdown("#### Entries")

        counts = dnc_get_counts()
        total = sum(counts.values())
        if total == 0:
            st.info("No manual DNC entries yet.")
        else:
            c1, c2, c3 = st.columns(3)
            c1.metric("Emails",  f"{counts.get('email',  0):,}")
            c2.metric("Phones",  f"{counts.get('phone',  0):,}")
            c3.metric("Domains", f"{counts.get('domain', 0):,}")

            filter_type = st.selectbox("Filter by type", ["all", "email", "phone", "domain"], key="dnc_filter")
            ft = None if filter_type == "all" else filter_type
            preview_df = dnc_get_recent(ft, limit=100)
            st.caption(f"Showing {len(preview_df):,} most recent entries — download CSV for the full list.")
            st.dataframe(preview_df, use_container_width=True, hide_index=True)

            st.download_button(
                "Download as CSV",
                data=dnc_to_csv_bytes(ft),
                file_name=f"dnc_additions{'_' + filter_type if filter_type != 'all' else ''}.csv",
                mime="text/csv",
                key="dnc_download_csv",
            )


# ════════════════════════════════════════════════════════════════
# TAB 3 — ADMIN
# ════════════════════════════════════════════════════════════════
with tab_admin:
    if not ADMIN_PASSWORD:
        st.warning("ADMIN_PASSWORD env var is not set — admin panel is disabled.")
    else:
        pwd = st.text_input("Admin password", type="password", key="admin_pwd")
        admin_ok = pwd == ADMIN_PASSWORD

        # ── Internal DNC lookup ──────────────────────────────────────────────
        st.markdown("#### Look Up a Contact in Internal DNC Lists")
        lookup_val = st.text_input(
            "Email, phone number, or domain",
            placeholder="e.g. john@example.com  or  7326917161  or  example.com",
            key="lookup_val",
        )
        if st.button("Check Internal DNC", key="btn_lookup"):
            if not admin_ok:
                st.error("Incorrect password.")
            elif not lookup_val.strip():
                st.warning("Enter a value to look up.")
            else:
                dnc = load_internal_dnc()
                v = lookup_val.strip()
                found = []
                cleaned_email = clean_email(v)
                if cleaned_email and cleaned_email in dnc["emails"]:
                    found.append("**Email** — matched in DNC lists")
                cleaned_domain = clean_domain(v)
                if cleaned_domain and cleaned_domain in dnc["domains"]:
                    found.append(f"**Domain** (`{cleaned_domain}`) — matched in DNC lists")
                cleaned_phone = normalize_phone_e164(v)
                if cleaned_phone and cleaned_phone in dnc["phones"]:
                    found.append(f"**Phone** (`{cleaned_phone}`) — matched in DNC lists")
                if found:
                    for line in found:
                        st.markdown(line)
                else:
                    st.info("Not found in any internal DNC list.")

        st.divider()

        # ── TCPA Cache ───────────────────────────────────────────────────────
        st.markdown("#### TCPA Cache")
        if st.button("Refresh TCPA Cache from Google Drive", key="btn_refresh_cache"):
            if not admin_ok:
                st.error("Incorrect password.")
            else:
                with st.spinner("Downloading tcpa_cache.db from Google Drive…"):
                    ok, msg = refresh_tcpa_cache_from_drive()
                if ok:
                    st.success(msg)
                else:
                    st.error(f"Download failed: {msg}")

        st.divider()

        # ── Seed DNC Additions DB from Google Drive ──────────────────────────
        st.markdown("#### Seed DNC Additions DB from Google Drive")
        if st.button("Seed DNC Additions DB from Google Drive", key="btn_seed_dnc"):
            if not admin_ok:
                st.error("Incorrect password.")
            else:
                with st.spinner("Downloading dnc_additions.db from Google Drive…"):
                    ok, msg = refresh_dnc_additions_from_drive()
                if ok:
                    st.success(msg)
                else:
                    st.error(f"Download failed: {msg}")

        st.divider()

        # ── Single TCPA lookup ───────────────────────────────────────────────
        st.markdown("#### Check a Phone Number Against TCPA API")
        tcpa_lookup_num = st.text_input(
            "Phone number (any format)",
            placeholder="e.g. +1 (732) 691-7161  or  7326917161",
            key="tcpa_lookup_num",
        )
        if st.button("Check TCPA", key="btn_tcpa_lookup"):
            if not admin_ok:
                st.error("Incorrect password.")
            elif not (TCPA_USER and TCPA_PASS):
                st.error("TCPA credentials are not configured on the server.")
            elif not tcpa_lookup_num.strip():
                st.warning("Enter a phone number.")
            else:
                normalised = clean_phone(tcpa_lookup_num.strip())
                if not normalised:
                    st.error("Could not parse a valid phone number from that input.")
                else:
                    st.write(f"Checking `{normalised}` (normalised from `{tcpa_lookup_num.strip()}`)…")
                    try:
                        results = scrub_tcpa_batch([normalised], TCPA_USER, TCPA_PASS)
                        result  = results.get(normalised, {})
                        if str(result.get("clean", "1")) == "0":
                            status_array = result.get("status_array") or []
                            mapping = {
                                "federal_dnc": "federal_dnc",
                                "state_dnc":   "state_dnc",
                                "tcpa":        "tcpa_litigator",
                                "complainers": "complainer",
                                "complainer":  "complainer",
                            }
                            if status_array:
                                vals = [mapping[v] for v in status_array if v in mapping]
                            else:
                                vals = []
                                if result.get("on_federal_dnc") == "Y": vals.append("federal_dnc")
                                if result.get("on_state_dnc")   == "Y": vals.append("state_dnc")
                                if result.get("on_tcpa")        == "Y": vals.append("tcpa_litigator")
                                if result.get("on_complainers") == "Y": vals.append("complainer")
                            label = ";".join(vals) if vals else "flagged"
                            st.error(f"Flagged — `{label}`")
                        elif result:
                            st.success("Clean — not found on any TCPA list.")
                        else:
                            st.warning("No result returned for this number.")
                    except Exception as exc:
                        st.error(f"API error: {exc}")

        st.divider()

        # ── Download DBs ─────────────────────────────────────────────────────
        st.markdown("#### Download Databases")
        db_defs = [
            ("TCPA Cache",     TCPA_CACHE_DB,    "tcpa_cache"),
            ("DNC Additions",  DNC_ADDITIONS_DB, "dnc_additions"),
        ]
        for label, db_path, stem in db_defs:
            st.markdown(f"**{label}** — `{db_path}`")
            if not os.path.exists(db_path):
                st.caption("File not found on disk.")
                continue
            size_mb = os.path.getsize(db_path) / 1024 / 1024
            st.caption(f"{size_mb:.1f} MB")
            dl1, dl2 = st.columns(2)
            if admin_ok:
                dl1.download_button(
                    f"Download {stem}.db",
                    data=db_as_bytes(db_path),
                    file_name=f"{stem}.db",
                    mime="application/octet-stream",
                    key=f"dl_db_{stem}",
                )
                # Build CSV in memory
                try:
                    con = sqlite3.connect(db_path)
                    tables = [r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()]
                    if tables:
                        df_all = pd.concat(
                            [pd.read_sql(f"SELECT * FROM {t}", con).assign(_table=t) for t in tables],
                            ignore_index=True
                        )
                        csv_bytes = df_all.to_csv(index=False).encode()
                        dl2.download_button(
                            f"⬇️ {stem}.csv",
                            data=csv_bytes,
                            file_name=f"{stem}.csv",
                            mime="text/csv",
                            key=f"dl_csv_{stem}",
                        )
                    con.close()
                except Exception as e:
                    dl2.warning(f"CSV export failed: {e}")
            else:
                st.caption("Enter admin password above to enable downloads.")
