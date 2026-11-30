# app.py — multi-page router

import streamlit as st

pg = st.navigation([
    st.Page("dashboard.py", title="Dashboard",           icon=":material/dashboard:"),
    st.Page("rag.py",       title="RAG: Transcripts",   icon=":material/search:"),
    st.Page("agent.py",     title="AI Data Agent",      icon=":material/smart_toy:"),
])
pg.run()
