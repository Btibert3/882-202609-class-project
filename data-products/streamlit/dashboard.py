# dashboard.py — AutoElite operational dashboard (marts layer)

import pandas as pd
import streamlit as st
from google.cloud import bigquery

PROJECT_ID = "btibert-ba882-fall26"
STAGING    = f"{PROJECT_ID}.dev_autoelite_staging"
MARTS      = f"{PROJECT_ID}.dev_autoelite_marts"

client = bigquery.Client(project=PROJECT_ID)

st.title("AutoElite Motors — Dashboard")
st.caption("Reads from the **BigQuery marts layer** built by the class pipeline.")


@st.cache_data(show_spinner=False)
def fetch(query: str) -> pd.DataFrame:
    return client.query(query).to_dataframe()


# ------------------------------------------------------------------------------
# KPIs
# ------------------------------------------------------------------------------
kpi = fetch(f"""
    SELECT
        COUNT(*)                             AS line_items,
        COUNT(DISTINCT order_id)             AS orders,
        COUNT(DISTINCT customer_id)          AS customers,
        COUNT(DISTINCT rep_id)               AS reps,
        ROUND(SUM(line_total), 2)            AS total_revenue,
        ROUND(AVG(line_total), 2)            AS avg_order_value
    FROM `{MARTS}.fct_order_items`
""").iloc[0]

col1, col2, col3, col4 = st.columns(4)
col1.metric("Line Items",      f"{int(kpi['line_items']):,}")
col2.metric("Orders",          f"{int(kpi['orders']):,}")
col3.metric("Customers",       f"{int(kpi['customers']):,}")
col4.metric("Sales Reps",      f"{int(kpi['reps']):,}")

col5, col6 = st.columns(2)
col5.metric("Total Revenue",   f"${kpi['total_revenue']:,.0f}")
col6.metric("Avg Order Value", f"${kpi['avg_order_value']:,.0f}")

st.divider()

# ------------------------------------------------------------------------------
# Sidebar filters
# ------------------------------------------------------------------------------
with st.sidebar:
    st.header("Filters")

    reps_df = fetch(f"""
        SELECT rep_id, first_name || ' ' || last_name AS rep_name
        FROM `{MARTS}.dim_reps`
        ORDER BY last_name
    """)
    rep_options  = ["All"] + reps_df["rep_name"].tolist()
    selected_rep = st.selectbox("Sales Rep", rep_options)

    states_df    = fetch(f"SELECT DISTINCT customer_state FROM `{MARTS}.fct_order_items` ORDER BY 1")
    state_options = ["All"] + states_df["customer_state"].dropna().tolist()
    selected_state = st.selectbox("Customer State", state_options)


def where_clause() -> str:
    clauses = []
    if selected_rep != "All":
        rep_id = reps_df.loc[reps_df["rep_name"] == selected_rep, "rep_id"].iat[0]
        clauses.append(f"rep_id = '{rep_id}'")
    if selected_state != "All":
        clauses.append(f"customer_state = '{selected_state}'")
    return ("WHERE " + " AND ".join(clauses)) if clauses else ""


# ------------------------------------------------------------------------------
# Tabs
# ------------------------------------------------------------------------------
tab_orders, tab_products, tab_reps, tab_geo = st.tabs(["Orders", "Products", "Reps", "Geography"])

# ── Orders ────────────────────────────────────────────────────────────────────
with tab_orders:
    st.subheader("Revenue Over Time")
    rev_time = fetch(f"""
        SELECT
            DATE_TRUNC(order_date, MONTH)    AS month,
            ROUND(SUM(line_total), 2)        AS revenue
        FROM `{MARTS}.fct_order_items`
        {where_clause()}
        GROUP BY 1 ORDER BY 1
    """)
    st.line_chart(rev_time.set_index("month")["revenue"])

    st.subheader("Order Line Items")
    df = fetch(f"""
        SELECT
            order_item_id,
            order_date,
            order_status,
            rep_first_name || ' ' || rep_last_name       AS rep_name,
            customer_first_name || ' ' || customer_last_name AS customer,
            customer_state,
            product_name,
            quantity,
            unit_price,
            line_total
        FROM `{MARTS}.fct_order_items`
        {where_clause()}
        ORDER BY order_date DESC
        LIMIT 500
    """)
    st.dataframe(df, width="stretch")

# ── Products ──────────────────────────────────────────────────────────────────
with tab_products:
    st.subheader("Revenue by Product")
    prod = fetch(f"""
        SELECT
            product_name,
            COUNT(DISTINCT order_id)         AS orders,
            SUM(quantity)                    AS units_sold,
            ROUND(SUM(line_total), 2)        AS total_revenue,
            ROUND(AVG(line_total), 2)        AS avg_revenue
        FROM `{MARTS}.fct_order_items`
        {where_clause()}
        GROUP BY product_name
        ORDER BY total_revenue DESC
    """)
    st.bar_chart(prod.set_index("product_name")["total_revenue"])

    col_a, col_b = st.columns(2)
    with col_a:
        st.caption("Units sold by product")
        st.bar_chart(prod.set_index("product_name")["units_sold"])
    with col_b:
        st.caption("Average revenue per line item")
        st.bar_chart(prod.set_index("product_name")["avg_revenue"])

    st.dataframe(prod, width="stretch")

# ── Reps ──────────────────────────────────────────────────────────────────────
with tab_reps:
    st.subheader("Rep Performance")
    reps = fetch(f"""
        SELECT
            rep_first_name || ' ' || rep_last_name AS rep_name,
            COUNT(DISTINCT order_id)               AS orders,
            COUNT(DISTINCT customer_id)            AS customers,
            ROUND(SUM(line_total), 2)              AS total_revenue,
            ROUND(AVG(line_total), 2)              AS avg_order_value
        FROM `{MARTS}.fct_order_items`
        {where_clause()}
        GROUP BY rep_name
        ORDER BY total_revenue DESC
        LIMIT 20
    """)
    st.bar_chart(reps.set_index("rep_name")["total_revenue"])

    col_a, col_b = st.columns(2)
    with col_a:
        st.caption("Orders per rep (top 20)")
        st.bar_chart(reps.set_index("rep_name")["orders"])
    with col_b:
        st.caption("Avg order value per rep (top 20)")
        st.bar_chart(reps.set_index("rep_name")["avg_order_value"])

    st.dataframe(reps, width="stretch")

# ── Geography ─────────────────────────────────────────────────────────────────
with tab_geo:
    st.subheader("Revenue by Customer State")
    geo = fetch(f"""
        SELECT
            customer_state                   AS state,
            COUNT(DISTINCT customer_id)      AS customers,
            COUNT(DISTINCT order_id)         AS orders,
            ROUND(SUM(line_total), 2)        AS total_revenue
        FROM `{MARTS}.fct_order_items`
        {where_clause()}
        WHERE customer_state IS NOT NULL
        GROUP BY state
        ORDER BY total_revenue DESC
    """)
    st.bar_chart(geo.set_index("state")["total_revenue"])

    col_a, col_b = st.columns(2)
    with col_a:
        st.caption("Customers by state")
        st.bar_chart(geo.set_index("state")["customers"])
    with col_b:
        st.caption("Orders by state")
        st.bar_chart(geo.set_index("state")["orders"])

    st.dataframe(geo, width="stretch")

# ------------------------------------------------------------------------------
# Teaching notes
# ------------------------------------------------------------------------------
with st.expander("What this page demonstrates"):
    st.markdown("""
- **Marts layer**: all queries hit `fct_order_items` and `dim_*` — the clean, joined tables built by dbt
- **Single source of truth**: `fct_order_items` already has rep, customer, and product names denormalized — no joins needed in the app
- **Caching**: `@st.cache_data` so repeated interactions don't re-query BigQuery
- **Sidebar filters**: dynamically build a `WHERE` clause and pass it to every query
""")
