import streamlit as st

import config as cfg
from src.insights import observations
from src.profiles import hourly_profile
from src.ui import data, active_filters, show_reports

st.title("Weather Analytics")
st.caption(f"Rainy days have at least {cfg.RAIN_THRESHOLD} mm of rain. Seasonal groups use common month boundaries across cities.")
_, months, _ = data()
profile = hourly_profile()
filtered, choices = active_filters(months, profile)
show_reports(filtered, choices, observations(filtered), profile=profile)