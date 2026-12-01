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

_SCRIPT_DIR_APP  = os.path.dirname(os.path.abspath(__file__))
TCPA_CACHE_DB    = os.environ.get("TCPA_CACHE_DB", os.path.join(_SCRIPT_DIR_APP, "tcpa_cache.db"))
TCPA_CACHE_TTL   = 60

_SCRIPT_DIR      = os.path.dirname(os.path.abspath(__file__))
INTERNAL_DNC_DIR = os.environ.get("INTERNAL_DNC_DIR", os.path.join(_SCRIPT_DIR, "internal_dnc"))

DRIVE_FILE_IDS = {
    "Emails.csv":  os.environ.get("EMAILS_DRIVE_ID", ""),
    "Phones.csv":  os.environ.get("PHONES_DRIVE_ID", ""),
    "Domains.csv": os.environ.get("DOMAINS_DRIVE_ID", ""),
}

TCPA_CACHE_DRIVE_ID    = os.environ.get("TCPA_CACHE_DRIVE_ID", "")
DNC_ADDITIONS_DRIVE_ID = os.environ.get("DNC_ADDITIONS_DRIVE_ID", "12Gdlx_4ef4qNlDjFLJQjWE9hhhtKbLZ2")

DNC_ADDITIONS_DB = os.environ.get(
    "DNC_ADDITIONS_DB",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "dnc_additions.db")
)

LABEL_INTERNAL_DNC = "internal_dnc"


# ============================================================
# DNC ADDITIONS DB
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

def dnc_add_entry(entry_type, value, added_by, notes=""):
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

def dnc_load_additions():
    emails, phones, domains = set(), set(), set()
    if not os.path.exists(DNC_ADDITIONS_DB):
        return {"emails": emails, "phones": phones, "domains": domains}
    try:
        con = _dnc_conn()
        for row_type, value in con.execute("SELECT type, value FROM dnc_additions"):
            if row_type == "email":    emails.add(value)
            elif row_type == "phone":  phones.add(value)
            elif row_type == "domain": domains.add(value)
        con.close()
    except Exception:
        pass
    return {"emails": emails, "phones": phones, "domains": domains}

def dnc_get_counts():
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

def dnc_get_recent(entry_type=None, limit=100):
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

def dnc_to_csv_bytes(entry_type=None):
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

@st.cache_data(show_spinner=False)
def db_as_bytes(path, _mtime):
    with open(path, "rb") as f:
        return f.read()


# ============================================================
# HELPERS
# ============================================================
def save_uploaded_to_disk(uploaded_file):
    suffix = os.path.splitext(uploaded_file.name)[1] or ".csv"
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=suffix)
    tmp.write(uploaded_file.getbuffer())
    tmp_path = tmp.name
    tmp.close()
    return tmp_path

def find_col(df, patterns):
    for col in df.columns:
        lc = col.lower()
        for p in patterns:
            if p in lc:
                return col
    return None

def clean_email(email):
    if pd.isna(email): return None
    return re.sub(r"\s+", "", str(email).strip().lower())

def clean_phone(phone):
    if pd.isna(phone): return None
    digits = re.sub(r"\D", "", str(phone))
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    return digits if len(digits) == 10 else None

def normalize_phone_e164(value, default_region="US"):
    if not value: return None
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
# INTERNAL DNC
# ============================================================
@st.cache_data(show_spinner=False)
def load_internal_dnc():
    emails, phones, domains = set(), set(), set()
    logs = []
    mapping = {
        "Emails.csv":  ("Email",  "email",  normalize_suppression_email),
        "Phones.csv":  ("Phone",  "phone",  normalize_phone_e164),
        "Domains.csv": ("Domain", "domain", clean_domain),
    }
    targets = {"Email": emails, "Phone": phones, "Domain": domains}

    if not os.path.isdir(INTERNAL_DNC_DIR):
        logs.append(f"⚠️ Internal DNC folder not found at: {INTERNAL_DNC_DIR}")
        return {"emails": emails, "phones": phones, "domains": domains, "logs": logs}

    for filename, (preferred_col, fallback_hint, normalise) in mapping.items():
        path = os.path.join(INTERNAL_DNC_DIR, filename)
        if not os.path.exists(path):
            logs.append(f"⚠️ {filename} not found — skipping")
            continue
        try:
            col_idx = None
            target_set = targets[preferred_col]
            count = 0
            with open(path, newline="", encoding="utf-8-sig", errors="replace") as fh:
                reader = csv.reader(fh)
                try:
                    header = next(reader)
                except StopIteration:
                    logs.append(f"⚠️ {filename}: empty file")
                    continue
                for i, h in enumerate(header):
                    lh = h.strip().lower()
                    if h.strip() == preferred_col or fallback_hint in lh:
                        col_idx = i
                        break
                if col_idx is None:
                    logs.append(f"⚠️ {filename}: no usable column found (columns: {header})")
                    continue
                for row in reader:
                    if col_idx >= len(row):
                        continue
                    val = row[col_idx].strip()
                    if not val:
                        continue
                    v = normalise(val)
                    if v:
                        target_set.add(v)
                        count += 1
            logs.append(f"✅ Internal DNC / {filename}: {count:,} entries loaded")
        except Exception as exc:
            logs.append(f"⚠️ {filename} failed to load: {exc}")

    emails.discard(None); phones.discard(None); domains.discard(None)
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


def _count_rows(path):
    if not os.path.exists(path): return None
    try:
        with open(path, "rb") as f:
            return sum(1 for _ in f) - 1
    except Exception:
        return None

def refresh_internal_dnc_from_drive():
    missing = [name for name, fid in DRIVE_FILE_IDS.items() if not fid]
    if missing:
        return False, [], f"Drive file IDs not configured for: {', '.join(missing)}"
    os.makedirs(INTERNAL_DNC_DIR, exist_ok=True)
    results = []
    error_msg = None
    for filename, file_id in DRIVE_FILE_IDS.items():
        url  = f"https://drive.google.com/uc?export=download&id={file_id}"
        dest = os.path.join(INTERNAL_DNC_DIR, filename)
        rows_before = _count_rows(dest)
        try:
            resp = requests.get(url, timeout=60, allow_redirects=True)
            resp.raise_for_status()
            if b"virus scan warning" in resp.content[:2000].lower():
                resp = requests.get(url + "&confirm=t", timeout=60, allow_redirects=True)
                resp.raise_for_status()
            with open(dest, "wb") as f:
                f.write(resp.content)
            results.append({"File": filename,
                            "Rows Before": rows_before if rows_before is not None else "—",
                            "Rows After":  _count_rows(dest) or "—",
                            "Status": "✅ Updated"})
        except Exception as exc:
            results.append({"File": filename,
                            "Rows Before": rows_before if rows_before is not None else "—",
                            "Rows After": "—",
                            "Status": f"⚠️ Failed: {exc}"})
            error_msg = str(exc)
    return error_msg is None, results, error_msg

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
            return False, f"Download produced only {size_after} bytes."
        return True, (f"Downloaded {size_after/1024/1024:.1f} MB → `{TCPA_CACHE_DB}`"
                      + (f" (was {size_before/1024/1024:.1f} MB)" if size_before else ""))
    except Exception as exc:
        return False, str(exc)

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
            return False, f"Download produced only {size_after} bytes."
        os.replace(tmp_path, DNC_ADDITIONS_DB)
        return True, (f"Downloaded {size_after/1024/1024:.1f} MB → `{DNC_ADDITIONS_DB}`"
                      + (f" (was {size_before/1024/1024:.1f} MB)" if size_before else ""))
    except Exception as exc:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        return False, str(exc)


# ============================================================
# SUPPRESSION / CLEANING
# ============================================================
def load_suppression_data(files):
    emails, phones, domains = set(), set(), set()
    logs = []
    for f in files:
        fname = getattr(f, "name", str(f))
        tmp_path = None
        try:
            tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".csv")
            tmp.write(f.getbuffer())
            tmp_path = tmp.name
            tmp.close()
            col_types = {}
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
                        col_types[i] = "email"; col_names.append(col.strip())
                    elif "phone" in lc:
                        col_types[i] = "phone"; col_names.append(col.strip())
                    elif any(x in lc for x in ["domain", "website", "url"]):
                        col_types[i] = "domain"; col_names.append(col.strip())
                if not col_types:
                    logs.append(f"⚠️ {fname}: no usable columns (columns: {header})")
                    continue
                for row in reader:
                    row_count += 1
                    for i, kind in col_types.items():
                        if i >= len(row): continue
                        val = row[i].strip()
                        if not val: continue
                        if kind == "email":
                            v = normalize_suppression_email(val)
                            if v: emails.add(v)
                        elif kind == "phone":
                            v = normalize_phone_e164(val)
                            if v: phones.add(v)
                        elif kind == "domain":
                            v = clean_domain(val)
                            if v: domains.add(v)
            logs.append(f"✅ {fname}: {row_count:,} rows, columns used: {', '.join(col_names)}")
        except Exception as e:
            logs.append(f"⚠️ {fname} skipped: {e}")
        finally:
            if tmp_path:
                try: os.remove(tmp_path)
                except: pass
    return {"emails": emails, "phones": phones, "domains": domains, "logs": logs}

def clean_chunk(df, suppression, label):
    mask_keep = pd.Series(True, index=df.index)
    strict_email_col = find_col(df, ["email"])
    fallback_email_cols = [c for c in df.columns if "email" in c.lower()]
    email_cols = []
    if strict_email_col:
        email_cols.append(strict_email_col)
    for c in fallback_email_cols:
        if c not in email_cols:
            email_cols.append(c)
    for col in email_cols:
        mask_keep &= ~df[col].map(clean_email).isin(suppression["emails"])
    for col in [c for c in df.columns if "phone" in c.lower()]:
        mask_keep &= ~df[col].map(normalize_phone_e164).isin(suppression["phones"])
    for col in [c for c in df.columns if any(x in c.lower() for x in ["domain", "website", "url"])]:
        mask_keep &= ~df[col].map(clean_domain).isin(suppression["domains"])
    clean_df = df[mask_keep].copy()
    dnc_df   = df[~mask_keep].copy()
    if not dnc_df.empty:
        dnc_df["tcpa_dnc_status"] = label
    return clean_df, dnc_df, (~mask_keep).sum()

def process_files(files_to_clean, internal_dnc, extra_suppression):
    summary, logs = [], []
    clean_paths, tcpa_internal_paths, dnc_paths = {}, {}, {}
    has_extra = bool(extra_suppression["emails"] or extra_suppression["phones"] or extra_suppression["domains"])
    total_files = len(files_to_clean)
    global_bar    = st.progress(0)
    global_status = st.empty()

    for file_index, uploaded in enumerate(files_to_clean, start=1):
        global_status.write(f"Processing {uploaded.name} ({file_index}/{total_files})")
        global_bar.progress(int((file_index - 1) / total_files * 100))
        source_path = save_uploaded_to_disk(uploaded)
        clean_tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".csv"); clean_path = clean_tmp.name; clean_tmp.close()
        ti_tmp    = tempfile.NamedTemporaryFile(delete=False, suffix=".csv"); ti_path    = ti_tmp.name;    ti_tmp.close()
        dnc_tmp   = tempfile.NamedTemporaryFile(delete=False, suffix=".csv"); dnc_path   = dnc_tmp.name;   dnc_tmp.close()
        clean_first = ti_first = True
        rows_before = rem_idnc = rem_sup = 0
        cols_found  = []
        file_bar    = st.progress(0)
        file_status = st.empty()
        chunk_counter = 0
        try:
            for chunk in pd.read_csv(source_path, dtype=str, chunksize=CHUNK_SIZE,
                                     sep=",", engine="python", on_bad_lines="skip"):
                chunk_counter += 1
                rows_before += len(chunk)
                for c in chunk.columns:
                    lc = c.lower()
                    if "email" in lc: cols_found.append(c)
                    if "phone" in lc: cols_found.append(c)
                    if any(x in lc for x in ["domain", "website", "url"]): cols_found.append(c)
                chunk, dnc1, r1 = clean_chunk(chunk, internal_dnc, LABEL_INTERNAL_DNC)
                rem_idnc += r1
                if not dnc1.empty:
                    dnc1.to_csv(ti_path, index=False, mode="a", header=ti_first); ti_first = False
                if has_extra:
                    chunk, dnc2, r2 = clean_chunk(chunk, extra_suppression, LABEL_INTERNAL_DNC)
                    rem_sup += r2
                    if not dnc2.empty:
                        dnc2.to_csv(ti_path, index=False, mode="a", header=ti_first); ti_first = False
                chunk.to_csv(clean_path, index=False, mode="a", header=clean_first); clean_first = False
                file_bar.progress(min(100, chunk_counter * 5))
                file_status.write(f"{uploaded.name}: processed {chunk_counter} chunks…")
                del chunk; gc.collect()
            total_removed = rem_idnc + rem_sup
            logs.append(f"✔ {uploaded.name}: {rem_idnc:,} internal DNC, {rem_sup:,} suppression list")
            summary.append({
                "File": uploaded.name,
                "Identified Columns": ", ".join(sorted(set(cols_found))) or "None",
                "Rows Before": rows_before,
                "Removed by Internal DNC": rem_idnc,
                "Removed by Suppression": rem_sup,
                "Removed by TCPA Litigator": 0,
                "Removed by DNC (API)": 0,
                "Total Removed": total_removed,
                "Rows After": rows_before - total_removed,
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
# TCPA API + CACHE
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

def _cache_conn():
    con = sqlite3.connect(TCPA_CACHE_DB, check_same_thread=False)
    con.execute("""CREATE TABLE IF NOT EXISTS tcpa_cache (
        phone TEXT PRIMARY KEY,
        tcpa_dnc_status TEXT NOT NULL,
        checked_date TEXT NOT NULL
    )""")
    con.execute("CREATE INDEX IF NOT EXISTS idx_checked_date ON tcpa_cache(checked_date)")
    return con

def cache_lookup(phones):
    if not os.path.exists(TCPA_CACHE_DB) or not phones:
        return {}, list(phones)
    cutoff = (date.today() - timedelta(days=TCPA_CACHE_TTL)).isoformat()
    hits, misses = {}, []
    try:
        con = _cache_conn()
        BATCH = 900
        results = {}
        for i in range(0, len(phones), BATCH):
            chunk = phones[i:i+BATCH]
            placeholders = ",".join("?" * len(chunk))
            rows = con.execute(
                f"SELECT phone, tcpa_dnc_status, checked_date FROM tcpa_cache WHERE phone IN ({placeholders})",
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

def cache_write(entries):
    if not entries: return
    today = date.today().isoformat()
    rows = [(p, s, today) for p, s in entries.items()]
    try:
        con = _cache_conn()
        con.executemany("INSERT OR REPLACE INTO tcpa_cache VALUES (?,?,?)", rows)
        con.commit(); con.close()
    except Exception:
        pass

def cache_stats():
    if not os.path.exists(TCPA_CACHE_DB):
        return {"exists": False}
    try:
        con = _cache_conn()
        total, = con.execute("SELECT COUNT(*) FROM tcpa_cache").fetchone()
        min_date, max_date = con.execute("SELECT MIN(checked_date), MAX(checked_date) FROM tcpa_cache").fetchone()
        cutoff = (date.today() - timedelta(days=TCPA_CACHE_TTL)).isoformat()
        fresh, = con.execute("SELECT COUNT(*) FROM tcpa_cache WHERE checked_date >= ?", (cutoff,)).fetchone()
        con.close()
        return {"exists": True, "total": total, "fresh": fresh, "min_date": min_date, "max_date": max_date}
    except Exception as e:
        return {"exists": True, "error": str(e)}

def collect_phones_from_files(clean_paths):
    all_phones = set()
    for path in clean_paths.values():
        try:
            for chunk in pd.read_csv(path, dtype=str, chunksize=CHUNK_SIZE,
                                     engine="python", on_bad_lines="skip"):
                for col in [c for c in chunk.columns if "phone" in c.lower()]:
                    all_phones.update(chunk[col].dropna().map(clean_phone).dropna())
        except Exception:
            pass
    all_phones.discard(None); all_phones.discard("")
    return all_phones

def tcpa_scrub_cleaned_files(clean_paths, tcpa_internal_paths, dnc_paths, summary_df, user, password):
    st.info("Collecting phone numbers from cleaned files…")
    all_phones = collect_phones_from_files(clean_paths)
    phone_list = list(all_phones)
    st.write(f"  {len(phone_list):,} unique phone numbers to scrub")
    cache_hits, api_phones = cache_lookup(phone_list)
    st.write(f"  {len(cache_hits):,} served from cache · {len(api_phones):,} need API call")
    phone_status = {p: s for p, s in cache_hits.items() if s != "clear"}
    new_cache_entries = {}
    total_batches = max(1, (len(api_phones) + TCPA_BATCH_SIZE - 1) // TCPA_BATCH_SIZE)
    tcpa_bar = st.progress(0)
    tcpa_status = st.empty()
    for i, start in enumerate(range(0, len(api_phones), TCPA_BATCH_SIZE), 1):
        batch = api_phones[start:start + TCPA_BATCH_SIZE]
        tcpa_status.write(f"TCPA API: batch {i}/{total_batches} ({len(batch)} numbers)…")
        try:
            results = scrub_tcpa_batch(batch, user, password)
            for phone, result in results.items():
                if str(result.get("clean", "1")) == "0":
                    status_array = result.get("status_array") or []
                    mapping = {"federal_dnc": "federal_dnc", "state_dnc": "state_dnc",
                               "tcpa": "tcpa_litigator", "complainers": "complainer", "complainer": "complainer"}
                    if status_array:
                        vals = [mapping[v] for v in status_array if v in mapping]
                    else:
                        vals = []
                        if result.get("on_federal_dnc") == "Y": vals.append("federal_dnc")
                        if result.get("on_state_dnc")   == "Y": vals.append("state_dnc")
                        if result.get("on_tcpa")        == "Y": vals.append("tcpa_litigator")
                        if result.get("on_complainers") == "Y": vals.append("complainer")
                    status = ";".join(vals) if vals else "federal_dnc"
                    phone_status[phone] = status
                    new_cache_entries[phone] = status
                else:
                    new_cache_entries[phone] = "clear"
        except Exception as exc:
            st.warning(f"Batch {i} failed: {exc}")
        tcpa_bar.progress(int(i / total_batches * 100))
    tcpa_bar.progress(100)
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
                phone_cols    = [c for c in chunk.columns if "phone" in c.lower()]
                mask_flag     = pd.Series(False, index=chunk.index)
                matched_phone = pd.Series("", index=chunk.index)
                for col in phone_cols:
                    cleaned = chunk[col].map(clean_phone)
                    hits = cleaned.isin(flagged_phones)
                    mask_flag    |= hits
                    matched_phone = matched_phone.where(matched_phone != "", cleaned.where(hits, ""))
                flagged_chunk = chunk[mask_flag].copy()
                if not flagged_chunk.empty:
                    flagged_chunk["tcpa_dnc_status"] = matched_phone[mask_flag].map(
                        lambda p: phone_status.get(p, "federal_dnc")
                    )
                    mask_litigator = flagged_chunk["tcpa_dnc_status"].str.contains("tcpa_litigator", na=False)
                    ti_chunk  = flagged_chunk[mask_litigator]
                    dnc_chunk = flagged_chunk[~mask_litigator]
                    if not ti_chunk.empty:
                        ti_chunk.to_csv(ti_path, index=False, mode="a", header=not ti_has_rows)
                        ti_has_rows = True; rem_litigator += len(ti_chunk)
                    if not dnc_chunk.empty:
                        dnc_chunk.to_csv(dnc_path, index=False, mode="a", header=not dnc_has_rows)
                        dnc_has_rows = True; rem_dnc_api += len(dnc_chunk)
                chunk[~mask_flag].to_csv(new_clean_path, index=False, mode="a", header=clean_first)
                clean_first = False
                del chunk; gc.collect()
            os.remove(clean_path)
            clean_paths[name] = new_clean_path
            tcpa_removed = rem_litigator + rem_dnc_api
            mask = summary_df["File"] == name
            summary_df.loc[mask, "Removed by TCPA Litigator"] = rem_litigator
            summary_df.loc[mask, "Removed by DNC (API)"]      = rem_dnc_api
            summary_df.loc[mask, "Total Removed"]             += tcpa_removed
            summary_df.loc[mask, "Rows After"]                -= tcpa_removed
            st.write(f"  ✔ {name}: {rem_litigator:,} TCPA litigator, {rem_dnc_api:,} DNC (federal/state/complainer)")
        except Exception as exc:
            st.warning(f"  ⚠️ {name} TCPA pass failed: {exc}")
            try: os.remove(new_clean_path)
            except: pass
    return summary_df


# ============================================================
# SHARED STYLES
# ============================================================
def apply_styles():
    st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');

:root {
    --bg:#f8f9fb; --surface:#ffffff; --border:#e2e8f0; --border-input:#cbd5e1;
    --text-primary:#0f172a; --text-secondary:#475569; --text-muted:#94a3b8;
    --accent:#2563eb; --accent-hover:#1d4ed8; --accent-dark:#1e40af;
    --btn-dark-bg:#1e293b; --btn-dark-hover:#334155;
}
@media (prefers-color-scheme: dark) {
    :root:not([data-theme="light"]) {
        --bg:#0f1117; --surface:#1a1d27; --border:#2d3348; --border-input:#3d4460;
        --text-primary:#f1f5f9; --text-secondary:#94a3b8; --text-muted:#64748b;
        --btn-dark-bg:#2d3348; --btn-dark-hover:#3d4460;
    }
}
:root[data-theme="dark"] {
    --bg:#0f1117; --surface:#1a1d27; --border:#2d3348; --border-input:#3d4460;
    --text-primary:#f1f5f9; --text-secondary:#94a3b8; --text-muted:#64748b;
    --btn-dark-bg:#2d3348; --btn-dark-hover:#3d4460;
}
html, body, [class*="css"] { font-family: 'Inter', sans-serif; }
.stApp { background-color: var(--bg) !important; }
#MainMenu, footer { visibility: hidden; }
h1,h2,h3 { color:var(--text-primary)!important; font-weight:700!important; letter-spacing:-0.02em; }
h2 { font-size:1.35rem!important; font-weight:700!important; }
h3 { font-size:1rem!important; font-weight:600!important; }
h4 { font-size:0.72rem!important; font-weight:600!important; color:var(--text-secondary)!important;
     text-transform:uppercase; letter-spacing:0.08em; margin-top:0.1rem!important; margin-bottom:0.5rem!important; }
.stButton > button { background-color:var(--accent); color:#fff; font-weight:500; font-size:0.84rem;
    padding:0.42rem 1rem; border-radius:5px; border:none; transition:background 0.12s; letter-spacing:0.01em; }
.stButton > button:hover { background-color:var(--accent-hover)!important; color:#fff; border:none; }
.stButton > button:active, .stButton > button:focus { background-color:var(--accent-dark)!important; color:#fff; border:none; box-shadow:none; }
.stDownloadButton > button { background-color:var(--btn-dark-bg); color:var(--text-primary); font-weight:500;
    font-size:0.84rem; padding:0.42rem 1rem; border-radius:5px; border:1px solid var(--border); transition:background 0.12s; }
.stDownloadButton > button:hover { background-color:var(--btn-dark-hover)!important; color:var(--text-primary); border:1px solid var(--border); }
.stTextInput > div > div > input, .stTextArea textarea { font-size:0.875rem; border-radius:5px;
    border:1px solid var(--border-input)!important; background:var(--surface)!important; color:var(--text-primary)!important; }
.stTextInput > div > div > input:focus, .stTextArea textarea:focus { border-color:var(--accent)!important; box-shadow:0 0 0 2px rgba(37,99,235,0.12)!important; }
[data-testid="stFileUploader"] { background:var(--surface); border:1.5px dashed var(--border-input); border-radius:7px; padding:0.75rem 1rem; }
[data-testid="stFileUploader"]:hover { border-color:var(--accent); }
[data-testid="stMetric"] { background:var(--surface); border:1px solid var(--border); border-radius:7px; padding:0.85rem 1.1rem; }
[data-testid="stMetricLabel"] { font-size:0.72rem!important; font-weight:600!important; color:var(--text-secondary)!important; text-transform:uppercase; letter-spacing:0.07em; }
[data-testid="stMetricValue"] { font-size:1.5rem!important; font-weight:700!important; color:var(--text-primary)!important; }
[data-testid="stMetricDelta"] { display:none; }
.stAlert { border-radius:5px; font-size:0.875rem; }
[data-testid="stDataFrame"] { border-radius:7px; border:1px solid var(--border); overflow:hidden; }
hr { border-color:var(--border)!important; margin:1.1rem 0!important; }
.stCaption, small { color:var(--text-muted)!important; font-size:0.8rem!important; }
.stCheckbox label { font-size:0.875rem; color:var(--text-primary); }
[data-testid="stTextInputRootElement"] button svg { color:var(--text-secondary); }
</style>
""", unsafe_allow_html=True)
