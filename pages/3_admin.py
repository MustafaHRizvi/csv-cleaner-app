import streamlit as st
st.set_page_config(page_title="Admin", layout="wide", initial_sidebar_state="collapsed")

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from utils import *

apply_styles()

st.markdown("## Admin")
st.markdown("---")

# ── password gate ────────────────────────────────────────────────────────────
if "admin_authed" not in st.session_state:
    st.session_state["admin_authed"] = False
if not st.session_state["admin_authed"]:
    pw = st.text_input("Admin password", type="password")
    if st.button("Unlock"):
        if pw == ADMIN_PASSWORD:
            st.session_state["admin_authed"] = True
            st.rerun()
        else:
            st.error("Incorrect password.")
    st.stop()

# ── DNC lookup ───────────────────────────────────────────────────────────────
st.markdown("#### DNC Lookup")
with st.expander("Look up an email, phone, or domain", expanded=False):
    lookup_val = st.text_input("Value to look up")
    if st.button("Look up") and lookup_val.strip():
        additions = dnc_load_additions()
        checks = [
            ("email (normalized)",  normalize_suppression_email(lookup_val), additions["emails"]),
            ("phone (E164)",        normalize_phone_e164(lookup_val),        additions["phones"]),
            ("domain",              clean_domain(lookup_val),                additions["domains"]),
        ]
        found_any = False
        for label, normalised, dnc_set in checks:
            if normalised and normalised in dnc_set:
                st.error(f"❌ Found in DNC as {label}: `{normalised}`")
                found_any = True
        if not found_any:
            st.success("✅ Not found in DNC additions DB.")

st.markdown("---")

# ── refresh DNC additions from Drive ─────────────────────────────────────────
st.markdown("#### Seed / Refresh DNC DB from Drive")
with st.expander("Download dnc_additions.db from Google Drive", expanded=False):
    st.caption(f"Drive ID: `{DNC_ADDITIONS_DRIVE_ID or '(not configured)'}`")
    if st.button("Download DNC Additions DB"):
        with st.spinner("Downloading…"):
            ok, msg = refresh_dnc_additions_from_drive()
        if ok:
            st.success(msg)
        else:
            st.error(msg)

st.markdown("---")

# ── refresh internal DNC CSVs from Drive ─────────────────────────────────────
st.markdown("#### Refresh Internal DNC Files from Drive")
with st.expander("Re-download Emails.csv / Phones.csv / Domains.csv", expanded=False):
    configured = {k: bool(v) for k, v in DRIVE_FILE_IDS.items()}
    for fname, is_set in configured.items():
        st.caption(f"{'✅' if is_set else '⚠️'} {fname}: {'configured' if is_set else 'Drive ID not set'}")
    if st.button("Refresh Internal DNC"):
        with st.spinner("Downloading…"):
            ok, results, err = refresh_internal_dnc_from_drive()
        if results:
            st.dataframe(pd.DataFrame(results), use_container_width=True)
        if not ok:
            st.error(f"One or more files failed: {err}")
        else:
            st.success("All files updated.")

st.markdown("---")

# ── refresh TCPA cache from Drive ─────────────────────────────────────────────
st.markdown("#### Refresh TCPA Cache from Drive")
with st.expander("Re-download tcpa_cache.db", expanded=False):
    stats = cache_stats()
    if stats.get("exists"):
        if "error" in stats:
            st.caption(f"Cache error: {stats['error']}")
        else:
            st.caption(
                f"Cache: {stats['total']:,} total · {stats['fresh']:,} fresh "
                f"({stats['min_date']} → {stats['max_date']})"
            )
    else:
        st.caption("Cache file not found.")
    if st.button("Refresh TCPA Cache"):
        with st.spinner("Downloading…"):
            ok, msg = refresh_tcpa_cache_from_drive()
        if ok:
            st.success(msg)
        else:
            st.error(msg)

st.markdown("---")

# ── single TCPA lookup ────────────────────────────────────────────────────────
st.markdown("#### Single Phone TCPA Check")
with st.expander("Look up one phone number via TCPA API", expanded=False):
    phone_input = st.text_input("Phone number")
    if st.button("Check TCPA") and phone_input.strip():
        normalised_ph = normalize_phone_e164(phone_input.strip())
        if not normalised_ph:
            st.error("Could not parse a valid phone number.")
        elif not TCPA_USER or not TCPA_PASS:
            st.error("TCPA credentials not configured.")
        else:
            with st.spinner("Querying TCPA API…"):
                try:
                    result = scrub_tcpa_batch([clean_phone(phone_input.strip())], TCPA_USER, TCPA_PASS)
                    st.json(result)
                except Exception as e:
                    st.error(str(e))

st.markdown("---")

# ── download DBs ──────────────────────────────────────────────────────────────
st.markdown("#### Download Databases")
with st.expander("Download SQLite DB files", expanded=False):
    db_files = {
        "dnc_additions.db": DNC_ADDITIONS_DB,
        "tcpa_cache.db":    TCPA_CACHE_DB,
    }
    for label, path in db_files.items():
        if os.path.exists(path):
            mtime = os.path.getmtime(path)
            size_mb = os.path.getsize(path) / 1024 / 1024
            st.caption(f"{label}: {size_mb:.1f} MB")
            data = db_as_bytes(path, mtime)
            st.download_button(
                f"Download {label}",
                data=data,
                file_name=label,
                mime="application/octet-stream",
                key=f"dl_{label}",
            )
        else:
            st.caption(f"{label}: not found")

if st.button("Lock Admin"):
    st.session_state["admin_authed"] = False
    st.rerun()
