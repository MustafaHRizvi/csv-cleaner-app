import streamlit as st
st.set_page_config(page_title="Clean Files", layout="wide", initial_sidebar_state="collapsed")

import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from utils import *

apply_styles()

st.markdown("## Clean Files")
st.markdown("Upload CSVs to suppress against the internal DNC list and optional extra suppression files.")
st.markdown("---")

col1, col2 = st.columns([2, 1])
with col1:
    st.markdown("#### Files to Clean")
    files_to_clean = st.file_uploader(
        "Upload CSV files", type=["csv"], accept_multiple_files=True, key="clean_files"
    )
with col2:
    st.markdown("#### Suppression Files *(optional)*")
    suppression_files = st.file_uploader(
        "Upload extra suppression CSVs", type=["csv"], accept_multiple_files=True, key="sup_files"
    )

run_tcpa = st.checkbox(
    "Also scrub against TCPA Litigator List (phone numbers only)",
    value=False
)

if st.button("Run Cleaning", disabled=not files_to_clean):
    with st.spinner("Loading internal DNC…"):
        internal_dnc = load_internal_dnc()
    for log in internal_dnc.get("logs", []):
        st.caption(log)

    extra_suppression = {"emails": set(), "phones": set(), "domains": set()}
    if suppression_files:
        with st.spinner("Loading suppression files…"):
            sup_data = load_suppression_data(suppression_files)
        extra_suppression = sup_data
        for log in sup_data.get("logs", []):
            st.caption(log)

    summary_df, logs, clean_paths, tcpa_internal_paths, dnc_paths = process_files(
        files_to_clean, internal_dnc, extra_suppression
    )
    for log in logs:
        st.caption(log)

    if run_tcpa and TCPA_USER and TCPA_PASS:
        summary_df = tcpa_scrub_cleaned_files(
            clean_paths, tcpa_internal_paths, dnc_paths, summary_df, TCPA_USER, TCPA_PASS
        )
    elif run_tcpa:
        st.warning("TCPA credentials not configured (TCPA_USER / TCPA_PASS env vars).")

    st.markdown("---")
    st.markdown("#### Summary")
    st.dataframe(summary_df, use_container_width=True)

    st.markdown("#### Download Results")
    zip_buf = io.BytesIO()
    with ZipFile(zip_buf, "w") as zf:
        for name, path in clean_paths.items():
            if os.path.exists(path) and os.path.getsize(path) > 0:
                zf.write(path, f"clean/{name}")
        for name, path in tcpa_internal_paths.items():
            if os.path.exists(path) and os.path.getsize(path) > 0:
                zf.write(path, f"removed/{name}")
        for name, path in dnc_paths.items():
            if os.path.exists(path) and os.path.getsize(path) > 0:
                zf.write(path, f"dnc/{name}")
    zip_buf.seek(0)
    st.download_button(
        "Download ZIP",
        data=zip_buf,
        file_name=f"cleaned_{datetime.now().strftime('%Y%m%d_%H%M')}.zip",
        mime="application/zip",
    )

    for paths in [clean_paths, tcpa_internal_paths, dnc_paths]:
        for p in paths.values():
            try: os.remove(p)
            except: pass
