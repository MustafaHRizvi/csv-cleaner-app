import streamlit as st
st.set_page_config(page_title="DNC Manager", layout="wide", initial_sidebar_state="collapsed")

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from utils import *

apply_styles()

st.markdown("## DNC Manager")
st.markdown("Add and review entries in the DNC additions database.")
st.markdown("---")

# ── login ──────────────────────────────────────────────────────────────────
if "dnc_logged_in" not in st.session_state:
    st.session_state["dnc_logged_in"] = False
if not st.session_state["dnc_logged_in"]:
    with st.form("dnc_login"):
        st.markdown("#### Sign In")
        username = st.text_input("Username")
        password = st.text_input("Password", type="password")
        submitted = st.form_submit_button("Sign In")
        if submitted:
            if dnc_check_login(username, password):
                st.session_state["dnc_logged_in"] = True
                st.session_state["dnc_username"] = username.strip().lower()
                st.rerun()
            else:
                st.error("Invalid credentials.")
    st.stop()

username = st.session_state.get("dnc_username", "unknown")

# ── add entry ───────────────────────────────────────────────────────────────
st.markdown("#### Add DNC Entry")
with st.form("add_dnc"):
    col1, col2 = st.columns([1, 2])
    with col1:
        entry_type = st.selectbox("Type", ["email", "phone", "domain"])
    with col2:
        value = st.text_input("Value")
    notes = st.text_input("Notes *(optional)*")
    if st.form_submit_button("Add Entry"):
        if value.strip():
            ok, msg = dnc_add_entry(entry_type, value.strip(), username, notes)
            if ok:
                st.success(msg)
            else:
                st.error(msg)
        else:
            st.warning("Please enter a value.")

st.markdown("---")

# ── counts ──────────────────────────────────────────────────────────────────
counts = dnc_get_counts()
c1, c2, c3 = st.columns(3)
c1.metric("Emails", f"{counts['email']:,}")
c2.metric("Phones", f"{counts['phone']:,}")
c3.metric("Domains", f"{counts['domain']:,}")

st.markdown("---")

# ── recent entries ───────────────────────────────────────────────────────────
st.markdown("#### Recent Entries *(last 100)*")
filter_type = st.selectbox("Filter by type", ["all", "email", "phone", "domain"], key="dnc_filter")
df = dnc_get_recent(None if filter_type == "all" else filter_type, limit=100)
if df.empty:
    st.info("No entries yet.")
else:
    st.dataframe(df, use_container_width=True)

st.markdown("---")

# ── download ─────────────────────────────────────────────────────────────────
st.markdown("#### Download")
dl_type = st.selectbox("Export type", ["all", "email", "phone", "domain"], key="dnc_dl_type")
csv_bytes = dnc_to_csv_bytes(None if dl_type == "all" else dl_type)
st.download_button(
    f"Download {dl_type} DNC CSV",
    data=csv_bytes,
    file_name=f"dnc_{dl_type}_{datetime.now().strftime('%Y%m%d')}.csv",
    mime="text/csv",
)

if st.button("Sign Out"):
    st.session_state["dnc_logged_in"] = False
    st.session_state.pop("dnc_username", None)
    st.rerun()
