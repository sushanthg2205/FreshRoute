"""FreshRoute interactive grocery delivery analytics dashboard."""

import pandas as pd
import plotly.express as px
import streamlit as st
from dashboard.data_access import (
    GOLD_TABLES,
    clear_dashboard_cache,
    load_all_gold_tables,
)

# =========================================================
# PAGE CONFIGURATION
# =========================================================

st.set_page_config(
    page_title="FreshRoute | Analytics Control Tower",
    page_icon="🛒",
    layout="wide",
    initial_sidebar_state="expanded",
)


# =========================================================
# CUSTOM STYLING
# =========================================================

st.markdown(
    """
    <style>
        .main {
            background-color: #f7f9fc;
        }

        .block-container {
            padding-top: 1.5rem;
            padding-bottom: 2rem;
        }

        .metric-card {
            background: white;
            padding: 18px;
            border-radius: 12px;
            border: 1px solid #e5eaf1;
            box-shadow: 0 2px 8px rgba(0,0,0,0.04);
            min-height: 105px;
        }

        .metric-label {
            color: #64748b;
            font-size: 14px;
            font-weight: 500;
        }

        .metric-value {
            color: #14213d;
            font-size: 27px;
            font-weight: 700;
            margin-top: 5px;
        }

        .section-subtitle {
            color: #64748b;
            font-size: 14px;
        }
    </style>
    """,
    unsafe_allow_html=True,
)


# =========================================================
# CONSTANTS
# =========================================================

CURRENCY_SYMBOL = "₹"

PAGES = [
    "Executive Overview",
    "Sales Analytics",
    "Product Analytics",
    "Store Analytics",
    "Delivery Analytics",
    "Payments & Refunds",
    "Inventory Intelligence",
    "Customer Analytics",
    "Data Explorer",
]


# =========================================================
# FORMATTING HELPERS
# =========================================================


def format_number(value, decimals=0):
    """Format a numeric value for dashboard display."""
    if pd.isna(value):
        return "N/A"

    return f"{value:,.{decimals}f}"


def format_currency(value, decimals=2):
    """Format an amount in Indian rupees."""
    if pd.isna(value):
        return "N/A"

    return f"{CURRENCY_SYMBOL}{value:,.{decimals}f}"


def metric_card(label, value):
    """Render a consistent KPI card."""
    st.markdown(
        f"""
        <div class="metric-card">
            <div class="metric-label">{label}</div>
            <div class="metric-value">{value}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def empty_message():
    """Display a message when a filtered dataset is empty."""
    st.info("No records are available for the selected filters.")


def safe_sum(df, column):
    """Calculate a safe numeric sum."""
    if column not in df.columns or df.empty:
        return 0

    values = pd.to_numeric(df[column], errors="coerce")
    return values.fillna(0).sum()


def safe_mean(df, column):
    """Calculate a safe numeric average."""
    if column not in df.columns or df.empty:
        return 0

    values = pd.to_numeric(df[column], errors="coerce").dropna()

    if values.empty:
        return 0

    return values.mean()


def csv_download(df, filename, label="Download CSV"):
    """Provide a CSV download for a DataFrame."""
    st.download_button(
        label=label,
        data=df.to_csv(index=False).encode("utf-8"),
        file_name=filename,
        mime="text/csv",
        width="content",
    )


# =========================================================
# FILTER HELPERS
# =========================================================


def date_filter(df, column, label):
    """Display a date range filter and return filtered records."""
    if df.empty or column not in df.columns:
        return df

    result = df.copy()

    result[column] = pd.to_datetime(
        result[column],
        errors="coerce",
    )

    result = result.dropna(subset=[column])

    if result.empty:
        return result

    minimum = result[column].min().date()
    maximum = result[column].max().date()

    selected = st.date_input(
        label,
        value=(minimum, maximum),
        min_value=minimum,
        max_value=maximum,
        key=f"date_{column}",
    )

    if isinstance(selected, tuple) and len(selected) == 2:
        start_date, end_date = selected

        return result[
            result[column].dt.date.between(
                start_date,
                end_date,
            )
        ]

    return result


def category_filter(df, column, label, key):
    """Display a multiselect category filter."""
    if df.empty or column not in df.columns:
        return df

    values = sorted(df[column].dropna().astype(str).unique().tolist())

    if not values:
        return df

    selected = st.multiselect(
        label,
        options=values,
        default=values,
        key=key,
    )

    return df[df[column].astype(str).isin(selected)]


# =========================================================
# LOAD GOLD DATA
# =========================================================


@st.cache_data(ttl=60, show_spinner="Loading FreshRoute Gold tables...")
def get_dashboard_data():
    """Load and cache all Gold Iceberg tables."""
    return load_all_gold_tables()


try:
    datasets = get_dashboard_data()

    kpis = datasets["Business KPIs"]
    daily_sales = datasets["Daily Sales"]
    products = datasets["Product Performance"]
    stores = datasets["Store Performance"]
    customers = datasets["Customer Analytics"]
    deliveries = datasets["Delivery Performance"]
    partners = datasets["Partner Performance"]
    payments = datasets["Payment Analytics"]
    inventory = datasets["Inventory Health"]

except Exception as exc:
    st.error("Unable to load FreshRoute Gold tables.")
    st.exception(exc)
    st.stop()


if kpis.empty:
    st.error("The gold_business_kpis table is empty.")
    st.stop()


business = kpis.iloc[0]


# =========================================================
# SIDEBAR NAVIGATION
# =========================================================

st.sidebar.title("🛒 FreshRoute")
st.sidebar.caption("Analytics Control Tower")
st.sidebar.divider()

selected_page = st.sidebar.radio(
    "Navigation",
    PAGES,
    index=0,
)

st.sidebar.divider()

st.sidebar.markdown("### Data Platform")
st.sidebar.success("Iceberg Catalog Connected")
st.sidebar.caption("Catalog: freshroute")
st.sidebar.caption("Namespace: freshroute")

st.sidebar.markdown("### Data Freshness")
st.sidebar.caption("Gold tables cached for 60 seconds")

if st.sidebar.button(
    "🔄 Refresh Dashboard",
    width="stretch",
):
    get_dashboard_data.clear()
    clear_dashboard_cache()
    st.rerun()

st.sidebar.divider()
st.sidebar.caption("FreshRoute Analytics Lakehouse")
st.sidebar.caption("Local Apache Iceberg • Streamlit • Plotly")


# =========================================================
# PAGE HEADER
# =========================================================

st.title(f"🛒 {selected_page}")

st.markdown(
    """
    <p class="section-subtitle">
        Grocery delivery analytics powered by FreshRoute Gold tables.
    </p>
    """,
    unsafe_allow_html=True,
)


# =========================================================
# 1. EXECUTIVE OVERVIEW
# =========================================================

if selected_page == "Executive Overview":
    st.subheader("Business Performance")

    col1, col2, col3, col4 = st.columns(4)

    with col1:
        metric_card(
            "Total Orders",
            format_number(business["total_orders"]),
        )

    with col2:
        metric_card(
            "Delivered Orders",
            format_number(business["delivered_orders"]),
        )

    with col3:
        metric_card(
            "Net Delivered Revenue",
            format_currency(business["net_delivered_revenue"]),
        )

    with col4:
        metric_card(
            "Average Order Value",
            format_currency(business["average_order_value"]),
        )

    st.write("")

    col5, col6, col7, col8 = st.columns(4)

    with col5:
        metric_card(
            "Cancelled Orders",
            format_number(business["cancelled_orders"]),
        )

    with col6:
        metric_card(
            "Delivery Completion",
            f"{business['delivery_completion_rate_pct']:.2f}%",
        )

    with col7:
        metric_card(
            "Payment Success",
            f"{business['payment_success_rate_pct']:.2f}%",
        )

    with col8:
        metric_card(
            "Processed Refunds",
            format_number(business["processed_refund_count"]),
        )

    st.divider()

    left, right = st.columns(2)

    with left:
        st.subheader("Daily Revenue Trend")

        chart_data = daily_sales.copy()

        if not chart_data.empty:
            chart_data["order_date"] = pd.to_datetime(
                chart_data["order_date"],
                errors="coerce",
            )

            chart_data = chart_data.dropna(subset=["order_date"])

            fig = px.line(
                chart_data.sort_values("order_date"),
                x="order_date",
                y="gross_delivered_revenue",
                markers=True,
                title="Gross Delivered Revenue",
                labels={
                    "order_date": "Date",
                    "gross_delivered_revenue": "Revenue (₹)",
                },
            )

            fig.update_layout(
                hovermode="x unified",
                height=350,
            )

            st.plotly_chart(
                fig,
                width="stretch",
            )
        else:
            empty_message()

    with right:
        st.subheader("Order Status Distribution")

        status_data = pd.DataFrame(
            {
                "Order Status": [
                    "Delivered",
                    "Cancelled",
                    "Processing",
                    "Out for Delivery",
                ],
                "Orders": [
                    business["delivered_orders"],
                    business["cancelled_orders"],
                    business["processing_orders"],
                    business["out_for_delivery_orders"],
                ],
            }
        )

        fig = px.pie(
            status_data,
            names="Order Status",
            values="Orders",
            hole=0.55,
            title="Order Status Breakdown",
        )

        fig.update_layout(height=350)

        st.plotly_chart(
            fig,
            width="stretch",
        )

    st.divider()

    left, right = st.columns(2)

    with left:
        st.subheader("Top 10 Products")

        top_products = products.nlargest(
            10,
            "product_revenue",
        )

        if not top_products.empty:
            fig = px.bar(
                top_products.sort_values("product_revenue"),
                x="product_revenue",
                y="product_name",
                orientation="h",
                title="Revenue by Product",
                labels={
                    "product_revenue": "Revenue (₹)",
                    "product_name": "Product",
                },
            )

            st.plotly_chart(
                fig,
                width="stretch",
            )
        else:
            empty_message()

    with right:
        st.subheader("Payment Performance")

        payment_status = payments.groupby(
            "payment_status",
            as_index=False,
        )["payment_count"].sum()

        if not payment_status.empty:
            fig = px.bar(
                payment_status,
                x="payment_status",
                y="payment_count",
                title="Payments by Status",
                labels={
                    "payment_status": "Payment Status",
                    "payment_count": "Payments",
                },
            )

            st.plotly_chart(
                fig,
                width="stretch",
            )
        else:
            empty_message()


# =========================================================
# 2. SALES ANALYTICS
# =========================================================

elif selected_page == "Sales Analytics":
    st.subheader("Sales Performance Analysis")

    filtered_sales = date_filter(
        daily_sales,
        "order_date",
        "Select Sales Date Range",
    )

    if not filtered_sales.empty:
        col1, col2, col3 = st.columns(3)

        with col1:
            metric_card(
                "Orders",
                format_number(safe_sum(filtered_sales, "total_orders")),
            )

        with col2:
            metric_card(
                "Delivered Revenue",
                format_currency(
                    safe_sum(
                        filtered_sales,
                        "gross_delivered_revenue",
                    )
                ),
            )

        with col3:
            metric_card(
                "Average Order Value",
                format_currency(
                    safe_mean(
                        filtered_sales,
                        "average_order_value",
                    )
                ),
            )

        st.divider()

        fig = px.line(
            filtered_sales.sort_values("order_date"),
            x="order_date",
            y="gross_delivered_revenue",
            markers=True,
            title="Daily Revenue",
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )

        fig = px.bar(
            filtered_sales.sort_values("order_date"),
            x="order_date",
            y=[
                "delivered_orders",
                "cancelled_orders",
            ],
            title="Delivered vs Cancelled Orders",
            barmode="group",
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )

        csv_download(
            filtered_sales,
            "freshroute_daily_sales.csv",
        )

        with st.expander("View Daily Sales Records"):
            st.dataframe(
                filtered_sales,
                width="stretch",
            )

    else:
        empty_message()


# =========================================================
# 3. PRODUCT ANALYTICS
# =========================================================

elif selected_page == "Product Analytics":
    st.subheader("Product Performance")

    filtered_products = category_filter(
        products,
        "category",
        "Filter Product Categories",
        "product_category_filter",
    )

    if not filtered_products.empty:
        col1, col2, col3 = st.columns(3)

        with col1:
            metric_card(
                "Products",
                format_number(filtered_products["product_id"].nunique()),
            )

        with col2:
            metric_card(
                "Units Sold",
                format_number(safe_sum(filtered_products, "units_sold")),
            )

        with col3:
            metric_card(
                "Product Revenue",
                format_currency(
                    safe_sum(
                        filtered_products,
                        "product_revenue",
                    )
                ),
            )

        st.divider()

        top_products = filtered_products.nlargest(
            15,
            "product_revenue",
        )

        fig = px.bar(
            top_products.sort_values("product_revenue"),
            x="product_revenue",
            y="product_name",
            orientation="h",
            color="category",
            title="Top 15 Products by Revenue",
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )

        category_revenue = filtered_products.groupby(
            "category",
            as_index=False,
        ).agg(
            product_revenue=("product_revenue", "sum"),
            units_sold=("units_sold", "sum"),
        )

        fig = px.pie(
            category_revenue,
            names="category",
            values="product_revenue",
            hole=0.4,
            title="Revenue by Category",
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )

        csv_download(
            filtered_products,
            "freshroute_product_performance.csv",
        )

        with st.expander("View Product Records"):
            st.dataframe(
                filtered_products,
                width="stretch",
            )

    else:
        empty_message()


# =========================================================
# 4. STORE ANALYTICS
# =========================================================

elif selected_page == "Store Analytics":
    st.subheader("Store Performance")

    filtered_stores = category_filter(
        stores,
        "city",
        "Filter Cities",
        "store_city_filter",
    )

    filtered_stores = category_filter(
        filtered_stores,
        "store_type",
        "Filter Store Types",
        "store_type_filter",
    )

    if not filtered_stores.empty:
        col1, col2, col3 = st.columns(3)

        with col1:
            metric_card(
                "Stores",
                format_number(filtered_stores["store_id"].nunique()),
            )

        with col2:
            metric_card(
                "Delivered Orders",
                format_number(
                    safe_sum(
                        filtered_stores,
                        "delivered_orders",
                    )
                ),
            )

        with col3:
            metric_card(
                "Store Revenue",
                format_currency(
                    safe_sum(
                        filtered_stores,
                        "gross_delivered_revenue",
                    )
                ),
            )

        st.divider()

        fig = px.bar(
            filtered_stores.nlargest(
                15,
                "gross_delivered_revenue",
            ),
            x="store_name",
            y="gross_delivered_revenue",
            color="city",
            title="Top Stores by Revenue",
        )

        fig.update_layout(xaxis_tickangle=-45)

        st.plotly_chart(
            fig,
            width="stretch",
        )

        fig = px.scatter(
            filtered_stores,
            x="delivered_orders",
            y="average_order_value",
            size="gross_delivered_revenue",
            color="city",
            hover_name="store_name",
            title="Store Orders vs Average Order Value",
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )

        csv_download(
            filtered_stores,
            "freshroute_store_performance.csv",
        )

        with st.expander("View Store Records"):
            st.dataframe(
                filtered_stores,
                width="stretch",
            )

    else:
        empty_message()


# =========================================================
# 5. DELIVERY ANALYTICS
# =========================================================

elif selected_page == "Delivery Analytics":
    st.subheader("Delivery Operations")

    filtered_deliveries = date_filter(
        deliveries,
        "delivery_date",
        "Select Delivery Date Range",
    )

    if not filtered_deliveries.empty:
        col1, col2, col3 = st.columns(3)

        with col1:
            metric_card(
                "Completed Deliveries",
                format_number(len(filtered_deliveries)),
            )

        with col2:
            average_delivery_time = safe_mean(
                filtered_deliveries,
                "delivery_duration_minutes",
            )

            metric_card(
                "Average Delivery Time",
                f"{average_delivery_time:.2f} min",
            )

        with col3:
            metric_card(
                "Delivery Partners",
                format_number(filtered_deliveries["partner_id"].nunique()),
            )

        st.divider()

        fig = px.histogram(
            filtered_deliveries,
            x="delivery_duration_minutes",
            nbins=30,
            title="Delivery Duration Distribution",
            labels={"delivery_duration_minutes": ("Delivery Duration (minutes)")},
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )

        daily_delivery = filtered_deliveries.groupby(
            "delivery_date",
            as_index=False,
        ).agg(
            average_delivery_minutes=(
                "delivery_duration_minutes",
                "mean",
            ),
            completed_deliveries=("order_id", "count"),
        )

        fig = px.line(
            daily_delivery.sort_values("delivery_date"),
            x="delivery_date",
            y="average_delivery_minutes",
            markers=True,
            title="Average Delivery Time Trend",
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )

        st.subheader("Partner Performance")

        fig = px.bar(
            partners.nlargest(
                15,
                "completed_deliveries",
            ),
            x="partner_name",
            y="completed_deliveries",
            color="vehicle_type",
            title="Top Delivery Partners",
        )

        fig.update_layout(xaxis_tickangle=-45)

        st.plotly_chart(
            fig,
            width="stretch",
        )

        csv_download(
            filtered_deliveries,
            "freshroute_delivery_performance.csv",
        )

        with st.expander("View Delivery Records"):
            st.dataframe(
                filtered_deliveries,
                width="stretch",
            )

    else:
        empty_message()


# =========================================================
# 6. PAYMENTS AND REFUNDS
# =========================================================

elif selected_page == "Payments & Refunds":
    st.subheader("Payment Analytics")

    col1, col2, col3, col4 = st.columns(4)

    with col1:
        metric_card(
            "Total Payments",
            format_number(business["total_payments"]),
        )

    with col2:
        metric_card(
            "Successful Payments",
            format_number(business["successful_payments"]),
        )

    with col3:
        metric_card(
            "Payment Success Rate",
            f"{business['payment_success_rate_pct']:.2f}%",
        )

    with col4:
        metric_card(
            "Processed Refund Amount",
            format_currency(business["processed_refund_amount"]),
        )

    st.divider()

    left, right = st.columns(2)

    with left:
        status_data = payments.groupby(
            "payment_status",
            as_index=False,
        ).agg(payment_count=("payment_count", "sum"))

        fig = px.pie(
            status_data,
            names="payment_status",
            values="payment_count",
            hole=0.45,
            title="Payment Status Distribution",
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )

    with right:
        method_data = payments.groupby(
            "payment_method",
            as_index=False,
        ).agg(
            total_payment_amount=(
                "total_payment_amount",
                "sum",
            )
        )

        fig = px.bar(
            method_data,
            x="payment_method",
            y="total_payment_amount",
            title="Payment Amount by Method",
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )

    st.divider()

    st.subheader("Refund Analysis")

    refund_col1, refund_col2 = st.columns(2)

    with refund_col1:
        metric_card(
            "Processed Refund Count",
            format_number(business["processed_refund_count"]),
        )

    with refund_col2:
        metric_card(
            "Delivered Order Refund Amount",
            format_currency(business["delivered_order_refund_amount"]),
        )

    st.caption(
        "Refund amounts and counts are sourced from the reconciled business KPI table."
    )

    csv_download(
        payments,
        "freshroute_payment_analytics.csv",
    )

    with st.expander("View Payment Analytics"):
        st.dataframe(
            payments,
            width="stretch",
        )


# =========================================================
# 7. INVENTORY INTELLIGENCE
# =========================================================

elif selected_page == "Inventory Intelligence":
    st.subheader("Inventory Health Monitoring")

    filtered_inventory = category_filter(
        inventory,
        "city",
        "Filter Cities",
        "inventory_city_filter",
    )

    filtered_inventory = category_filter(
        filtered_inventory,
        "category",
        "Filter Categories",
        "inventory_category_filter",
    )

    if not filtered_inventory.empty:
        low_stock = filtered_inventory[filtered_inventory["is_low_stock"].fillna(False)]

        healthy_stock = filtered_inventory[
            ~filtered_inventory["is_low_stock"].fillna(False)
        ]

        col1, col2, col3, col4 = st.columns(4)

        with col1:
            metric_card(
                "Inventory Records",
                format_number(len(filtered_inventory)),
            )

        with col2:
            metric_card(
                "Low Stock Records",
                format_number(len(low_stock)),
            )

        with col3:
            metric_card(
                "Healthy Stock Records",
                format_number(len(healthy_stock)),
            )

        with col4:
            metric_card(
                "Total Available Units",
                format_number(
                    safe_sum(
                        filtered_inventory,
                        "available_quantity",
                    )
                ),
            )

        st.divider()

        left, right = st.columns(2)

        with left:
            stock_data = pd.DataFrame(
                {
                    "Stock Status": [
                        "Low Stock",
                        "Healthy",
                    ],
                    "Records": [
                        len(low_stock),
                        len(healthy_stock),
                    ],
                }
            )

            fig = px.pie(
                stock_data,
                names="Stock Status",
                values="Records",
                hole=0.45,
                title="Inventory Health Distribution",
            )

            st.plotly_chart(
                fig,
                width="stretch",
            )

        with right:
            category_stock = filtered_inventory.groupby(
                "category",
                as_index=False,
            ).agg(
                available_quantity=(
                    "available_quantity",
                    "sum",
                ),
                reorder_quantity=(
                    "reorder_quantity",
                    "sum",
                ),
            )

            fig = px.bar(
                category_stock,
                x="category",
                y=[
                    "available_quantity",
                    "reorder_quantity",
                ],
                barmode="group",
                title="Available vs Reorder Quantity",
            )

            st.plotly_chart(
                fig,
                width="stretch",
            )

        st.divider()

        st.subheader("⚠️ Low Stock Alerts")

        if not low_stock.empty:
            alert_columns = [
                "product_name",
                "category",
                "store_name",
                "city",
                "available_quantity",
                "reorder_level",
                "reorder_quantity",
            ]

            alert_columns = [
                column for column in alert_columns if column in low_stock.columns
            ]

            st.dataframe(
                low_stock[alert_columns].sort_values("available_quantity"),
                width="stretch",
            )

            csv_download(
                low_stock,
                "freshroute_low_stock_alerts.csv",
                "Download Low Stock Alerts",
            )

        else:
            st.success("No low-stock records in the selected filters.")

        csv_download(
            filtered_inventory,
            "freshroute_inventory_health.csv",
            "Download Inventory Data",
        )

    else:
        empty_message()


# =========================================================
# 8. CUSTOMER ANALYTICS
# =========================================================

elif selected_page == "Customer Analytics":
    st.subheader("Customer Spending Analysis")

    filtered_customers = category_filter(
        customers,
        "customer_segment",
        "Filter Customer Segments",
        "customer_segment_filter",
    )

    filtered_customers = category_filter(
        filtered_customers,
        "city",
        "Filter Cities",
        "customer_city_filter",
    )

    if not filtered_customers.empty:
        col1, col2, col3 = st.columns(3)

        with col1:
            metric_card(
                "Customers",
                format_number(filtered_customers["customer_id"].nunique()),
            )

        with col2:
            metric_card(
                "Customer Spending",
                format_currency(
                    safe_sum(
                        filtered_customers,
                        "total_spend",
                    )
                ),
            )

        with col3:
            metric_card(
                "Average Customer Order Value",
                format_currency(
                    safe_mean(
                        filtered_customers,
                        "average_order_value",
                    )
                ),
            )

        st.divider()

        segment_data = filtered_customers.groupby(
            "customer_segment",
            as_index=False,
        ).agg(
            total_spend=("total_spend", "sum"),
            customer_count=("customer_id", "nunique"),
        )

        fig = px.bar(
            segment_data,
            x="customer_segment",
            y="total_spend",
            color="customer_segment",
            title="Spending by Customer Segment",
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )

        top_customers = filtered_customers.nlargest(
            15,
            "total_spend",
        )

        fig = px.bar(
            top_customers.sort_values("total_spend"),
            x="total_spend",
            y="customer_name",
            orientation="h",
            title="Top 15 Customers by Spending",
        )

        st.plotly_chart(
            fig,
            width="stretch",
        )

        csv_download(
            filtered_customers,
            "freshroute_customer_analytics.csv",
        )

        with st.expander("View Customer Records"):
            st.dataframe(
                filtered_customers,
                width="stretch",
            )

    else:
        empty_message()


# =========================================================
# 9. DATA EXPLORER
# =========================================================

elif selected_page == "Data Explorer":
    st.subheader("Gold Layer Data Explorer")

    selected_table_label = st.selectbox(
        "Select a Gold Table",
        list(GOLD_TABLES.keys()),
    )

    selected_table_name = GOLD_TABLES[selected_table_label]
    selected_df = datasets[selected_table_label]

    st.caption(f"Iceberg table: freshroute.{selected_table_name}")

    col1, col2, col3 = st.columns(3)

    with col1:
        metric_card(
            "Total Rows",
            format_number(len(selected_df)),
        )

    with col2:
        metric_card(
            "Total Columns",
            format_number(len(selected_df.columns)),
        )

    with col3:
        memory_mb = selected_df.memory_usage(deep=True).sum() / (1024 * 1024)

        metric_card(
            "Memory Usage",
            f"{memory_mb:.2f} MB",
        )

    st.divider()

    search_text = st.text_input(
        "Search across text columns",
        placeholder="Enter a value to search...",
    )

    display_df = selected_df.copy()

    if search_text.strip():
        text_columns = display_df.select_dtypes(include=["object", "string"]).columns

        if len(text_columns) > 0:
            search_mask = (
                display_df[text_columns]
                .apply(
                    lambda column: column.str.contains(
                        search_text,
                        case=False,
                        na=False,
                    )
                )
                .any(axis=1)
            )

            display_df = display_df[search_mask]

    page_size = st.selectbox(
        "Rows per page",
        [10, 25, 50, 100, 500],
        index=1,
    )

    total_pages = max(
        1,
        (len(display_df) + page_size - 1) // page_size,
    )

    page_number = st.number_input(
        "Page",
        min_value=1,
        max_value=total_pages,
        value=1,
        step=1,
    )

    start_index = (page_number - 1) * page_size
    end_index = start_index + page_size

    st.dataframe(
        display_df.iloc[start_index:end_index],
        width="stretch",
        height=500,
    )

    st.caption(
        f"Showing {min(start_index + 1, len(display_df)):,}–"
        f"{min(end_index, len(display_df)):,} "
        f"of {len(display_df):,} filtered records."
    )

    csv_download(
        display_df,
        f"{selected_table_name}.csv",
        "Download Selected Table as CSV",
    )

    with st.expander("Table Schema"):
        schema_data = pd.DataFrame(
            {
                "Column": selected_df.columns,
                "Data Type": [str(dtype) for dtype in selected_df.dtypes],
            }
        )

        st.dataframe(
            schema_data,
            width="stretch",
        )


# =========================================================
# FOOTER
# =========================================================

st.divider()

st.caption(
    "FreshRoute | Incremental Grocery Delivery Analytics Lakehouse "
    "| Local Apache Iceberg Gold Layer"
)
