import streamlit as st
st.set_page_config(page_title="CSV Cleaner", layout="wide", initial_sidebar_state="collapsed")

import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from utils import apply_styles

apply_styles()

pg = st.navigation([
    st.Page("pages/clean.py",  title="Clean Files",  url_path=""),
    st.Page("pages/dnc.py",    title="DNC Manager",  url_path="dnc"),
    st.Page("pages/admin.py",  title="Admin",        url_path="admin"),
])
pg.run()
