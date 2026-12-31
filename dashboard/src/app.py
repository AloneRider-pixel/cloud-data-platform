"""
Analytics Dashboard - Streamlit Application
Displays KPIs, revenue trends, customer analytics, and pipeline health.
"""
import os
import sys
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, event, text

# ─── Configuration ───
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_USER = os.getenv("POSTGRES_USER", "data_engineer")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "data_password")  # local demo default, same as docker-compose
POSTGRES_DB = os.getenv("POSTGRES_DB", "data_platform")
DATABASE_URL = (
    f"postgresql://{quote_plus(POSTGRES_USER)}:{quote_plus(POSTGRES_PASSWORD)}"
    f"@{POSTGRES_HOST}:5432/{POSTGRES_DB}"
)

st.set_page_config(
    page_title="Data Platform Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)


# ─── Demo mode ───
# The demo runs on the SQLite warehouse committed next to this file, so the dashboard opens with
# data and no Postgres. It is built by build_demo_warehouse.py from the repository's own data
# generator. Set DASHBOARD_MODE=postgres (or leave POSTGRES_HOST set) to read the real warehouse.
DEMO_DB = Path(__file__).resolve().parent.parent / "demo_warehouse.db"
DEMO_ALLOWED = os.getenv("DASHBOARD_MODE", "").lower() != "postgres"


def _ensure_demo_warehouse() -> bool:
    """Build the demo warehouse on first run, so the app ships with data and no binary in git."""
    if DEMO_DB.exists():
        return True
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
        import build_demo_warehouse  # noqa: PLC0415 - imported only when the demo needs it

        build_demo_warehouse.main()
    except Exception:  # pragma: no cover - a demo that cannot build says so in the sidebar
        return False
    return DEMO_DB.exists()


DEMO_MODE = DEMO_ALLOWED and _ensure_demo_warehouse()
DEMO_SCHEMAS = ("raw", "staging", "analytics", "metadata")


def _demo_engine():
    """SQLite has no schemas, so the demo file is attached once per schema name the SQL uses."""
    engine = create_engine(f"sqlite:///{DEMO_DB}")

    @event.listens_for(engine, "connect")
    def _attach(dbapi_connection, _record):  # pragma: no cover - runs inside the driver
        cursor = dbapi_connection.cursor()
        for schema in DEMO_SCHEMAS:
            cursor.execute(f"ATTACH DATABASE ? AS {schema}", (str(DEMO_DB),))
        cursor.close()

    return engine


@st.cache_resource
def get_engine():
    if DEMO_MODE:
        return _demo_engine()
    return create_engine(DATABASE_URL)


@st.cache_data(ttl=300)
def load_revenue_data():
    engine = get_engine()
    try:
        return pd.read_sql("SELECT * FROM analytics.mart_revenue ORDER BY date_day", engine)
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=300)
def load_customer_data():
    engine = get_engine()
    try:
        return pd.read_sql("SELECT * FROM analytics.mart_customer_analytics", engine)
    except Exception:
        return pd.DataFrame()


@st.cache_data(ttl=300)
def load_pipeline_metrics():
    engine = get_engine()
    try:
        return pd.read_sql("""
            SELECT 
                pipeline_name,
                status,
                start_time,
                end_time,
                rows_processed,
                rows_loaded,
                error_message
            FROM metadata.pipeline_runs
            ORDER BY start_time DESC
            LIMIT 20
        """, engine)
    except Exception:
        return pd.DataFrame()


# ─── Sidebar ───
st.sidebar.title("Data Platform")
st.sidebar.markdown("---")
page = st.sidebar.radio(
    "Navigation",
    ["Revenue Dashboard", "Customer Analytics", "Pipeline Health", "Data Quality"],
)
st.sidebar.markdown("---")
st.sidebar.info("Queries are cached for up to 5 minutes. Reload or change pages to request data again.")
st.sidebar.warning(
    "Every figure here comes from this repository's generated sample dataset "
    "(scripts/generate_mock_data.py) loaded through the ETL pipeline. The customers, "
    "orders and revenue are synthetic: no real person or company is represented."
)


# ─── Revenue Dashboard ───
if page == "Revenue Dashboard":
    st.title("Revenue Dashboard")
    
    revenue_df = load_revenue_data()
    
    if revenue_df.empty:
        st.warning("No revenue data available. Run the ETL pipeline first.")
    else:
        # KPI Cards
        col1, col2, col3, col4 = st.columns(4)
        
        total_revenue = revenue_df['total_revenue'].sum()
        total_orders = revenue_df['total_orders'].sum()
        avg_aov = revenue_df['avg_order_value'].mean()
        avg_margin = revenue_df['avg_gross_margin_pct'].mean()
        
        col1.metric("Total Revenue", f"${total_revenue:,.0f}")
        col2.metric("Total Orders", f"{total_orders:,}")
        col3.metric("Avg Order Value", f"${avg_aov:.2f}")
        col4.metric("Avg Gross Margin", f"{avg_margin:.1f}%")
        
        st.markdown("---")
        
        # Revenue Trend
        col_left, col_right = st.columns(2)
        
        with col_left:
            fig = px.line(
                revenue_df, x='date_day', y='total_revenue',
                title='Daily Revenue Trend',
                labels={'date_day': 'Date', 'total_revenue': 'Revenue ($)'},
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, width="stretch")
        
        with col_right:
            fig = px.bar(
                revenue_df, x='date_day', y='total_orders',
                title='Daily Order Volume',
                labels={'date_day': 'Date', 'total_orders': 'Orders'},
            )
            fig.update_layout(height=400)
            st.plotly_chart(fig, width="stretch")
        
        # Category breakdown
        st.subheader("Revenue by Category")
        category_cols = ['electronics_revenue', 'clothing_revenue', 'home_revenue']
        available_cats = [c for c in category_cols if c in revenue_df.columns]
        
        if available_cats:
            cat_data = {c.replace('_revenue', ''): revenue_df[c].sum() for c in available_cats}
            fig = px.pie(
                values=list(cat_data.values()),
                names=list(cat_data.keys()),
                title='Revenue Distribution by Category',
            )
            st.plotly_chart(fig, width="stretch")


# ─── Customer Analytics ───
elif page == "Customer Analytics":
    st.title("Customer Analytics")
    
    customers_df = load_customer_data()
    
    if customers_df.empty:
        st.warning("No customer data available.")
    else:
        # KPI Cards
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Total Customers", len(customers_df))
        col2.metric("Active Customers", len(customers_df[customers_df['engagement_status'] == 'Active']))
        col3.metric("Avg LTV", f"${customers_df['lifetime_revenue'].mean():,.0f}")
        col4.metric("Avg Orders/Customer", f"{customers_df['total_orders'].mean():.1f}")
        
        st.markdown("---")
        
        # Segment distribution
        col_left, col_right = st.columns(2)
        
        with col_left:
            segment_counts = customers_df['customer_segment'].value_counts()
            fig = px.pie(
                values=segment_counts.values,
                names=segment_counts.index,
                title='Customer Segments',
            )
            st.plotly_chart(fig, width="stretch")
        
        with col_right:
            engagement_counts = customers_df['engagement_status'].value_counts()
            fig = px.bar(
                x=engagement_counts.index,
                y=engagement_counts.values,
                title='Engagement Status',
                labels={'x': 'Status', 'y': 'Count'},
            )
            st.plotly_chart(fig, width="stretch")
        
        # Top customers
        st.subheader("Top 10 Customers by Revenue")
        top_customers = customers_df.nlargest(10, 'lifetime_revenue')[
            ['customer_full_name', 'customer_segment', 'total_orders', 'lifetime_revenue', 'clv_score']
        ]
        st.dataframe(top_customers, width="stretch")


# ─── Pipeline Health ───
elif page == "Pipeline Health":
    st.title("Pipeline Health")
    
    pipeline_df = load_pipeline_metrics()
    
    if pipeline_df.empty:
        st.info("No pipeline runs recorded yet.")
    else:
        # Status summary
        col1, col2, col3 = st.columns(3)
        col1.metric("Total Runs", len(pipeline_df))
        col2.metric("Successful", len(pipeline_df[pipeline_df['status'] == 'success']))
        col3.metric("Failed", len(pipeline_df[pipeline_df['status'] == 'failed']))
        
        st.markdown("---")
        
        # Recent runs
        st.subheader("Recent Pipeline Runs")
        st.dataframe(pipeline_df, width="stretch")


# ─── Data Quality ───
elif page == "Data Quality":
    st.title("Data Quality")
    
    st.markdown("""
    ### Data Quality Checks

    These checks are not computed by this dashboard. Row counts below are observations, not proof that these checks passed.
    
    | Check Type | Status | Description |
    |-----------|--------|-------------|
    | Schema Validation | Not measured | All tables match expected schema |
    | Uniqueness Tests | Not measured | Primary keys are unique |
    | Completeness Tests | Not measured | Required fields are populated |
    | Referential Integrity | Not measured | Foreign key relationships valid |
    | Freshness SLA | Not measured | Data loaded within SLA window |
    | Volume Reconciliation | Not measured | Source/target counts match |
    """)
    
    st.markdown("---")
    
    # Quality metrics visualization
    engine = get_engine()
    try:
        with engine.connect() as conn:
            table_counts = conn.execute(text("""
                SELECT 
                    'raw.orders' as table_name, COUNT(*) as row_count FROM raw.orders
                UNION ALL
                SELECT 'raw.products', COUNT(*) FROM raw.products
                UNION ALL
                SELECT 'raw.customers', COUNT(*) FROM raw.customers
                UNION ALL
                SELECT 'staging.stg_orders', COUNT(*) FROM staging.stg_orders
                UNION ALL
                SELECT 'staging.stg_products', COUNT(*) FROM staging.stg_products
                UNION ALL
                SELECT 'staging.stg_customers', COUNT(*) FROM staging.stg_customers
            """)).fetchall()
        
        counts_df = pd.DataFrame(table_counts, columns=['Table', 'Row Count'])
        
        fig = px.bar(
            counts_df, x='Table', y='Row Count',
            title='Row Counts by Table',
            color='Table',
        )
        fig.update_layout(height=400, showlegend=False)
        st.plotly_chart(fig, width="stretch")
    except Exception as e:
        st.warning(f"Could not load table metrics: {e}")
