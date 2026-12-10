import streamlit as st

from src.dashboard_utils import read_current
from src.profiles import hourly_profile
from src.ui import filters, result_data

st.set_page_config(page_title="ClimateScope", page_icon="🌦️", layout="wide",
                   initial_sidebar_state="expanded")
st.markdown("""
<style>
section[data-testid="stMain"] .block-container {
    max-width: 90rem;
    padding: 3.75rem 2rem 3rem;
}
[data-testid="stMetricValue"] { font-size: clamp(1.35rem, 2.4vw, 2rem); }
@media (max-width: 640px) {
    section[data-testid="stMain"] .block-container { padding-inline: 1rem; }
}
</style>
""", unsafe_allow_html=True)

page = st.navigation([
    st.Page("src/views/overview.py", title="Overview", icon=":material/dashboard:", default=True),
    st.Page("src/views/weather_analytics.py", title="Weather Analytics", icon=":material/monitoring:"),
    st.Page("src/views/hdfs_explorer.py", title="HDFS Explorer", icon=":material/storage:"),
    st.Page("src/views/data_quality.py", title="Data Quality and Validation", icon=":material/fact_check:"),
])
profile = hourly_profile()
if page.title in {"Overview", "Weather Analytics"}:
    # Widgets in the entry point retain one identity across both pages.
    try:
        months, _ = result_data(read_current(profile))
    except (FileNotFoundError, ValueError, KeyError, OSError):
        pass  # The selected page shows the detailed output error.
    else:
        filters(months, profile)
page.run()