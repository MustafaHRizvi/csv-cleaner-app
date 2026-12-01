import sys, os, json as _json
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from utils import *
from streamlit_javascript import st_javascript
import streamlit.components.v1 as _components

apply_styles()

st.markdown("## DNC Manager")
st.markdown("Add and review entries in the DNC additions database.")
st.markdown("---")

# ── read localStorage (returns 0 if not yet resolved or empty) ───────────────
saved_user = st_javascript("localStorage.getItem('dnc_saved_user') || ''")
saved_pass = st_javascript("localStorage.getItem('dnc_saved_pass') || ''")

if "dnc_logged_in" not in st.session_state:
    st.session_state["dnc_logged_in"] = False

# ── write to localStorage if credentials are queued from a previous login ─────
# Use components.html with window.parent.localStorage so both keys write in one
# script block — st_javascript deduplicates same-render calls and drops the second.
if st.session_state.get("_dnc_pending_save"):
    u = st.session_state["_dnc_pending_save"]["user"]
    p = st.session_state["_dnc_pending_save"]["password"]
    _components.html(
        f"""<script>
window.parent.localStorage.setItem('dnc_saved_user', {_json.dumps(u)});
window.parent.localStorage.setItem('dnc_saved_pass', {_json.dumps(p)});
</script>""",
        height=0,
    )
    st.session_state.pop("_dnc_pending_save", None)

# ── auto-login from localStorage ──────────────────────────────────────────────
if (
    not st.session_state["dnc_logged_in"]
    and isinstance(saved_user, str) and saved_user
    and isinstance(saved_pass, str) and saved_pass
    and dnc_check_login(saved_user, saved_pass)
):
    st.session_state["dnc_logged_in"] = True
    st.session_state["dnc_username"] = saved_user.strip().lower()

# ── login form ────────────────────────────────────────────────────────────────
if not st.session_state["dnc_logged_in"]:
    with st.form("dnc_login"):
        st.markdown("#### Sign In")
        username = st.text_input("Username")
        password = st.text_input("Password", type="password")
        remember = st.checkbox("Remember me on this browser")
        submitted = st.form_submit_button("Sign In")
        if submitted:
            if dnc_check_login(username, password):
                st.session_state["dnc_logged_in"] = True
                st.session_state["dnc_username"] = username.strip().lower()
                if remember:
                    # queue the save — password available now, localStorage write on next render
                    st.session_state["_dnc_pending_save"] = {
                        "user": username.strip().lower(),
                        "password": password,
                    }
                st.rerun()
            else:
                st.error("Invalid credentials.")
    st.stop()

username = st.session_state.get("dnc_username", "unknown")
is_remembered = isinstance(saved_user, str) and saved_user != ""

# ── add entry ─────────────────────────────────────────────────────────────────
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

counts = dnc_get_counts()
c1, c2, c3 = st.columns(3)
c1.metric("Emails", f"{counts['email']:,}")
c2.metric("Phones", f"{counts['phone']:,}")
c3.metric("Domains", f"{counts['domain']:,}")

st.markdown("---")

st.markdown("#### Recent Entries *(last 100)*")
filter_type = st.selectbox("Filter by type", ["all", "email", "phone", "domain"], key="dnc_filter")
df = dnc_get_recent(None if filter_type == "all" else filter_type, limit=100)
if df.empty:
    st.info("No entries yet.")
else:
    st.dataframe(df, use_container_width=True)

st.markdown("---")

st.markdown("#### Download")
dl_type = st.selectbox("Export type", ["all", "email", "phone", "domain"], key="dnc_dl_type")
csv_bytes = dnc_to_csv_bytes(None if dl_type == "all" else dl_type)
st.download_button(
    f"Download {dl_type} DNC CSV",
    data=csv_bytes,
    file_name=f"dnc_{dl_type}_{datetime.now().strftime('%Y%m%d')}.csv",
    mime="text/csv",
)

st.markdown("---")
col_a, col_b = st.columns(2)
with col_a:
    if st.button("Sign Out"):
        st.session_state["dnc_logged_in"] = False
        st.session_state.pop("dnc_username", None)
        st.rerun()
with col_b:
    label = "Forget this browser" if is_remembered else "Forget this browser"
    if st.button(label, disabled=not is_remembered):
        _components.html(
            """<script>
window.parent.localStorage.removeItem('dnc_saved_user');
window.parent.localStorage.removeItem('dnc_saved_pass');
</script>""",
            height=0,
        )
        st.session_state["dnc_logged_in"] = False
        st.session_state.pop("dnc_username", None)
        st.rerun()

if is_remembered:
    st.caption("🔒 Signed in automatically via saved browser login.")
