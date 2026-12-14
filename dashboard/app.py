"""TerraGuide Analytics Reporting Dashboard (Streamlit + Read-Only SQLite).

Launch command:
    streamlit run dashboard/app.py

This reporting interface reads exclusively from the approved Stage 3 SQLite
reporting database (default: ``data/loaded/teraguide_reporting.db``) in
read-only mode (``mode=ro``). It never connects to MongoDB, never reads CSV
files as its primary data source, and never writes to the reporting database.
"""

from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from dashboard import components, database

PAGES: tuple[str, ...] = (
    "Overview",
    "Property Analytics",
    "Buyer Analytics",
    "Transaction Analytics",
    "Buyer–Property Integration",
    "ETL Monitoring & Data Quality",
)

EMPTY_STATE_MESSAGE = (
    "No reporting data available. Run the approved ETL pipeline first."
)


def _format_currency_columns(df: pd.DataFrame, columns: tuple[str, ...]) -> pd.DataFrame:
    """Return a display copy with Philippine peso formatting while preserving numeric source DataFrames."""
    display = df.copy()
    for col in columns:
        if col in display.columns:
            display[col] = display[col].apply(components.format_php)
    return display


def _render_overview(db_path: Path) -> None:
    st.header("Overview")
    st.caption(
        "Executive summary dynamically calculated via live read-only SQL queries against the "
        "approved Stage 3 SQLite reporting database."
    )

    kpis = database.fetch_overview_kpis(db_path)

    row1 = st.columns(3)
    row1[0].metric("Total Properties", components.format_int(kpis["total_properties"]))
    row1[1].metric("Total Buyers", components.format_int(kpis["total_buyers"]))
    row1[2].metric("Total Transactions", components.format_int(kpis["total_transactions"]))

    row2 = st.columns(3)
    row2[0].metric(
        "Total Transaction Volume",
        components.format_php(kpis["total_transaction_volume"]),
    )
    row2[1].metric(
        "Average Property Price",
        components.format_php(kpis["avg_property_price"]),
    )
    row2[2].metric("Latest ETL Batch Status", str(kpis["latest_etl_status"]))

    st.divider()

    st.subheader("Latest Approved Batch Lineage")
    lineage_cols = st.columns(5)
    lineage_cols[0].metric("Latest Batch ID", kpis["latest_batch_id"] or "—")
    lineage_cols[1].metric(
        "Latest Transformation Run ID",
        kpis["latest_transformation_run_id"] or "Not recorded (historical)",
    )
    lineage_cols[2].metric("Latest Load Run ID", kpis["latest_load_run_id"] or "—")
    lineage_cols[3].metric(
        "Integrated Transactions (B-01)",
        components.format_int(kpis["total_integrated_transactions"]),
    )
    lineage_cols[4].metric("Last Load Timestamp (UTC)", kpis["latest_load_timestamp"] or "—")

    props_df = database.fetch_properties(db_path)
    tx_df = database.fetch_transactions(db_path)
    if props_df.empty and tx_df.empty:
        st.info(EMPTY_STATE_MESSAGE)
        return

    chart_cols = st.columns(2)
    with chart_cols[0]:
        if not props_df.empty:
            fig = components.build_category_bar_chart(
                props_df,
                "location",
                "Properties by Location",
                x_label="Location",
                y_label="Property Count",
            )
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("No property records available for location summary.")

    with chart_cols[1]:
        if not tx_df.empty:
            fig = components.build_category_bar_chart(
                tx_df,
                "status",
                "Transactions by Status",
                x_label="Transaction Status",
                y_label="Transaction Count",
            )
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("No transaction records available for status summary.")


def _render_property_analytics(db_path: Path) -> None:
    st.header("Property Analytics")
    st.caption("Source table: `properties` (read-only SQLite query with parameterized filters).")

    options = database.fetch_property_filter_options(db_path)
    if not options["locations"] and not options["statuses"] and options["min_price"] is None:
        st.info(EMPTY_STATE_MESSAGE)
        return

    with st.expander("Filter Properties", expanded=True):
        f_col1, f_col2, f_col3 = st.columns(3)
        selected_locations = f_col1.multiselect(
            "Location",
            options=options["locations"],
            default=options["locations"],
        )
        selected_types = f_col2.multiselect(
            "Property Type",
            options=options["types"],
            default=options["types"],
        )
        selected_statuses = f_col3.multiselect(
            "Property Status",
            options=options["statuses"],
            default=options["statuses"],
        )

        min_p = options["min_price"]
        max_p = options["max_price"]
        price_range: tuple[int, int] | None = None
        if min_p is not None and max_p is not None:
            if min_p < max_p:
                price_range = st.slider(
                    "Price Range (₱)",
                    min_value=int(min_p),
                    max_value=int(max_p),
                    value=(int(min_p), int(max_p)),
                )
            else:
                st.caption(f"All properties share the same price: {components.format_php(min_p)}")
                price_range = (int(min_p), int(max_p))

    if (
        (options["locations"] and not selected_locations)
        or (options["types"] and not selected_types)
        or (options["statuses"] and not selected_statuses)
    ):
        df = pd.DataFrame()
    else:
        df = database.fetch_properties(
            db_path,
            locations=selected_locations or None,
            types=selected_types or None,
            statuses=selected_statuses or None,
            min_price=price_range[0] if price_range else None,
            max_price=price_range[1] if price_range else None,
        )

    if df.empty:
        st.info("No properties match the selected filter criteria.")
        return

    prices = pd.to_numeric(df["price"], errors="coerce").dropna()
    avg_price = float(prices.mean()) if not prices.empty else None
    median_price = float(prices.median()) if not prices.empty else None
    min_filtered = float(prices.min()) if not prices.empty else None
    max_filtered = float(prices.max()) if not prices.empty else None

    kpis = st.columns(4)
    kpis[0].metric("Filtered Property Listings", components.format_int(len(df)))
    kpis[1].metric("Average Property Price", components.format_php(avg_price))
    kpis[2].metric("Median Property Price", components.format_php(median_price))
    kpis[3].metric(
        "Price Spread",
        f"{components.format_php(min_filtered, decimals=0)} – {components.format_php(max_filtered, decimals=0)}",
    )

    c1, c2 = st.columns(2)
    with c1:
        st.plotly_chart(
            components.build_category_bar_chart(
                df, "location", "Property Distribution by Location", x_label="Location", y_label="Properties"
            ),
            width="stretch",
        )
    with c2:
        st.plotly_chart(
            components.build_category_bar_chart(
                df, "type", "Property Distribution by Type", x_label="Property Type", y_label="Properties"
            ),
            width="stretch",
        )

    c3, c4 = st.columns(2)
    with c3:
        st.plotly_chart(
            components.build_category_bar_chart(
                df, "status", "Property Distribution by Status", x_label="Status", y_label="Properties"
            ),
            width="stretch",
        )
    with c4:
        st.plotly_chart(
            components.build_avg_price_by_category_chart(
                df, "location", "price", "Average Property Price by Location", group_label="Location"
            ),
            width="stretch",
        )

    st.plotly_chart(
        components.build_numeric_histogram(
            df, "price", "Property Price Distribution", x_label="Price (₱)", currency=True
        ),
        width="stretch",
    )

    st.subheader("Property Records")
    display_cols = [
        "_id", "name", "location", "type", "status", "price", "lotSize", "pricePerSqm", "size", "updatedAt"
    ]
    existing_cols = [c for c in display_cols if c in df.columns]
    st.dataframe(
        _format_currency_columns(df[existing_cols], ("price", "pricePerSqm")),
        width="stretch",
        hide_index=True,
    )


def _render_buyer_analytics(db_path: Path) -> None:
    st.header("Buyer Analytics")
    st.caption(
        "Source table: `buyers` (read-only SQLite query; nullable preference fields are displayed as 'Unspecified')."
    )

    df = database.fetch_buyers(db_path)
    if df.empty:
        st.info(EMPTY_STATE_MESSAGE)
        return

    bmin = pd.to_numeric(df["budgetMin"], errors="coerce").dropna()
    bmax = pd.to_numeric(df["budgetMax"], errors="coerce").dropna()
    lot_min = pd.to_numeric(df["minLotSize"], errors="coerce").dropna()

    kpis = st.columns(4)
    kpis[0].metric("Total Buyers", components.format_int(len(df)))
    kpis[1].metric("Average Minimum Budget", components.format_php(float(bmin.mean()) if not bmin.empty else None))
    kpis[2].metric("Average Maximum Budget", components.format_php(float(bmax.mean()) if not bmax.empty else None))
    kpis[3].metric(
        "Average Min Lot Size",
        f"{lot_min.mean():,.1f} sqm" if not lot_min.empty else "—",
    )

    c1, c2 = st.columns(2)
    with c1:
        if not bmax.empty:
            st.plotly_chart(
                components.build_numeric_histogram(
                    df, "budgetMax", "Buyer Maximum Budget Distribution", x_label="Maximum Budget (₱)", currency=True
                ),
                width="stretch",
            )
        else:
            st.info("No numeric budgetMax values available for distribution chart.")
    with c2:
        st.plotly_chart(
            components.build_category_bar_chart(
                df, "intendedUse", "Intended-Use Distribution", x_label="Intended Use", y_label="Buyers"
            ),
            width="stretch",
        )

    c3, c4 = st.columns(2)
    with c3:
        st.plotly_chart(
            components.build_category_bar_chart(
                df, "landType", "Land-Type Preferences", x_label="Land Type", y_label="Buyers"
            ),
            width="stretch",
        )
    with c4:
        st.plotly_chart(
            components.build_category_bar_chart(
                df, "location", "Location Preferences", x_label="Preferred Location", y_label="Buyers"
            ),
            width="stretch",
        )

    st.subheader("Buyer Records")
    display_cols = [
        "_id", "userId", "budgetMin", "budgetMax", "intendedUse", "landType", "location", "minLotSize", "updatedAt"
    ]
    existing_cols = [c for c in display_cols if c in df.columns]
    st.dataframe(
        _format_currency_columns(df[existing_cols], ("budgetMin", "budgetMax")),
        width="stretch",
        hide_index=True,
    )


def _render_transaction_analytics(db_path: Path) -> None:
    st.header("Transaction Analytics")
    st.caption(
        "Source table: `transactions` (read-only SQLite query using actual status values and parameterized filters)."
    )

    options = database.fetch_transaction_filter_options(db_path)
    if not options["statuses"] and options["min_amount"] is None:
        st.info(EMPTY_STATE_MESSAGE)
        return

    with st.expander("Filter Transactions", expanded=True):
        f1, f2, f3 = st.columns(3)
        selected_statuses = f1.multiselect(
            "Transaction Status",
            options=options["statuses"],
            default=options["statuses"],
        )

        start_date_str: str | None = None
        end_date_str: str | None = None
        if options["min_date"] and options["max_date"]:
            try:
                d_min = date.fromisoformat(options["min_date"])
                d_max = date.fromisoformat(options["max_date"])
                selected_dates = f2.date_input(
                    "Date Range",
                    value=(d_min, d_max),
                    min_value=d_min,
                    max_value=d_max,
                )
                if isinstance(selected_dates, tuple) and len(selected_dates) == 2:
                    start_date_str = selected_dates[0].isoformat()
                    end_date_str = selected_dates[1].isoformat()
                elif isinstance(selected_dates, date):
                    start_date_str = selected_dates.isoformat()
                    end_date_str = selected_dates.isoformat()
            except ValueError:
                f2.caption("No ISO date values available for date filtering.")
        else:
            f2.caption("No usable transaction dates available.")

        min_amt = options["min_amount"]
        max_amt = options["max_amount"]
        amt_range: tuple[float, float] | None = None
        if min_amt is not None and max_amt is not None:
            if min_amt < max_amt:
                amt_range = f3.slider(
                    "Transaction Amount Range (₱)",
                    min_value=float(min_amt),
                    max_value=float(max_amt),
                    value=(float(min_amt), float(max_amt)),
                )
            else:
                f3.caption(f"All transactions have amount: {components.format_php(min_amt)}")
                amt_range = (float(min_amt), float(max_amt))

    if options["statuses"] and not selected_statuses:
        df = pd.DataFrame()
    else:
        df = database.fetch_transactions(
            db_path,
            statuses=selected_statuses or None,
            start_date=start_date_str,
            end_date=end_date_str,
            min_amount=amt_range[0] if amt_range else None,
            max_amount=amt_range[1] if amt_range else None,
        )

    if df.empty:
        st.info("No transactions match the selected filter criteria.")
        return

    amounts = pd.to_numeric(df["amount"], errors="coerce").dropna()
    kpis = st.columns(3)
    kpis[0].metric("Total Transactions", components.format_int(len(df)))
    kpis[1].metric("Transaction Volume", components.format_php(float(amounts.sum()) if not amounts.empty else 0.0))
    kpis[2].metric(
        "Average Transaction Amount",
        components.format_php(float(amounts.mean()) if not amounts.empty else None),
    )

    c1, c2 = st.columns(2)
    with c1:
        st.plotly_chart(
            components.build_category_bar_chart(
                df, "status", "Transaction Status Distribution", x_label="Status", y_label="Transactions"
            ),
            width="stretch",
        )
    with c2:
        trend_fig = components.build_monthly_transaction_trend_chart(df)
        if trend_fig is not None:
            st.plotly_chart(trend_fig, width="stretch")
        else:
            st.info("No usable dates available to plot monthly transaction trends.")

    st.subheader("Transaction Records")
    display_cols = [
        "_id", "buyerId", "propertyId", "amount", "status", "completedAt", "createdAt", "notes"
    ]
    existing_cols = [c for c in display_cols if c in df.columns]
    st.dataframe(
        _format_currency_columns(df[existing_cols], ("amount",)),
        width="stretch",
        hide_index=True,
    )


def _render_buyer_property_integration(db_path: Path) -> None:
    st.header("Buyer–Property Integration (B-01)")
    st.caption(
        "Source table: `integrated_transactions` — read directly from approved Stage 2 B-01 output "
        "without recomputing joins in the dashboard."
    )

    df = database.fetch_integrated_transactions(db_path)
    if df.empty:
        st.info(
            "No integrated transaction records available in `integrated_transactions`. "
            "Ensure Stage 2 B-01 integration ran and Stage 3 SQLite load completed."
        )
        return

    amounts = pd.to_numeric(df["amount"], errors="coerce").dropna()
    prop_prices = pd.to_numeric(df["property_price"], errors="coerce").dropna()
    b_min = pd.to_numeric(df["buyer_budgetMin"], errors="coerce")
    b_max = pd.to_numeric(df["buyer_budgetMax"], errors="coerce")
    p_price = pd.to_numeric(df["property_price"], errors="coerce")

    comparable_mask = b_min.notna() & b_max.notna() & p_price.notna()
    within_budget_count = int(
        ((p_price >= b_min) & (p_price <= b_max) & comparable_mask).sum()
    )
    comparable_count = int(comparable_mask.sum())

    kpis = st.columns(4)
    kpis[0].metric("Integrated Transactions", components.format_int(len(df)))
    kpis[1].metric(
        "Integrated Volume",
        components.format_php(float(amounts.sum()) if not amounts.empty else 0.0),
    )
    kpis[2].metric(
        "Avg Matched Property Price",
        components.format_php(float(prop_prices.mean()) if not prop_prices.empty else None),
    )
    kpis[3].metric(
        "Within Buyer Budget",
        f"{within_budget_count} / {comparable_count}" if comparable_count else "N/A",
    )

    budget_fig = components.build_budget_vs_property_price_chart(df)
    if budget_fig is not None:
        st.plotly_chart(budget_fig, width="stretch")

    st.subheader("Integrated Transaction Matches")
    display_cols = [
        "_id",
        "status",
        "amount",
        "buyer_userId",
        "buyer_budgetMin",
        "buyer_budgetMax",
        "buyer_location",
        "propertyId",
        "property_name",
        "property_location",
        "property_type",
        "property_price",
        "completedAt",
    ]
    existing_cols = [c for c in display_cols if c in df.columns]
    st.dataframe(
        _format_currency_columns(
            df[existing_cols],
            ("amount", "buyer_budgetMin", "buyer_budgetMax", "property_price"),
        ),
        width="stretch",
        hide_index=True,
    )


def _render_etl_monitoring(db_path: Path) -> None:
    st.header("ETL Monitoring and Data Quality")
    st.caption(
        "Source tables: `load_log` and `rejected_records` (persistent Stage 3 audit history preserved across full reloads)."
    )
    st.info(
        "**Quarantine vs. Stage 3 Rejection Distinction:** Invalid source records and unmatched B-01 "
        "transactions caught during Stage 2 are quarantined as Parquet files under `data/quarantine/`. "
        "The SQLite `rejected_records` table tracks Stage 3 load-time rejections separately, while "
        "`load_log` records every Stage 3 batch outcome (`SUCCESS`, `FAILED`, `REJECTED`)."
    )

    log_df = database.fetch_load_log(db_path)
    summary_df = database.fetch_load_log_summary(db_path)
    rej_df = database.fetch_rejected_records(db_path)
    rej_summary_df = database.fetch_rejected_records_summary(db_path)

    if log_df.empty and rej_df.empty:
        st.info("No ETL load audit entries recorded yet in `load_log` or `rejected_records`.")
        return

    latest_row = log_df.iloc[0] if not log_df.empty else None
    if latest_row is not None:
        latest_batch_id = latest_row["batch_id"] or "—"
        raw_trn = latest_row["transformation_run_id"]
        latest_trn_id = (
            str(raw_trn)
            if pd.notna(raw_trn) and str(raw_trn).strip()
            else "Not recorded (historical)"
        )
        latest_load_run_id = latest_row["load_run_id"] or "—"
        latest_load_status = latest_row["final_load_status"] or "—"
        latest_val_status = latest_row["validation_status"] or "—"
        latest_gate_decision = (
            "REJECT"
            if latest_row.get("error_type") in ("QUALITY_GATE_REJECTED", "QUALITY_GATE_INTEGRITY_ERROR")
            else ("PASS" if latest_load_status == "SUCCESS" else latest_val_status)
        )
        latest_trn_status = (
            "SUCCESS"
            if (pd.notna(raw_trn) and str(raw_trn).strip() and latest_gate_decision == "PASS")
            else ("REJECTED" if latest_gate_decision == "REJECT" else "Historical / Unlinked")
        )

        st.subheader("Latest Batch Traceability & End-to-End Lineage")
        trace_row1 = st.columns(3)
        trace_row1[0].metric("Latest Batch ID", str(latest_batch_id))
        trace_row1[1].metric("Latest Transformation Run ID", latest_trn_id)
        trace_row1[2].metric("Latest Load Run ID", str(latest_load_run_id))

        trace_row2 = st.columns(3)
        trace_row2[0].metric("Transformation Status", latest_trn_status)
        trace_row2[1].metric("Quality Gate Decision", str(latest_gate_decision))
        trace_row2[2].metric("Load Status", str(latest_load_status))

        st.caption(
            f"**Lineage Flow:** Stage 1 Extraction (MongoDB → Raw Parquet) → "
            f"Stage 2 Transformation (`transformation_run_id={latest_trn_id}`) → "
            f"0.5% Quality Gate (`{latest_gate_decision}`) → "
            f"B-01 Integration → "
            f"Stage 3 SQLite Loading (`batch_id={latest_batch_id}`, `load_run_id={latest_load_run_id}`, status=`{latest_load_status}`)"
        )
        st.divider()

    status_counts = (
        dict(zip(summary_df["final_load_status"], summary_df["run_entries"]))
        if not summary_df.empty
        else {}
    )
    kpis = st.columns(4)
    kpis[0].metric("Total Load Log Entries", components.format_int(len(log_df)))
    kpis[1].metric("Successful Entries", components.format_int(status_counts.get("SUCCESS", 0)))
    kpis[2].metric(
        "Failed / Rejected Entries",
        components.format_int(status_counts.get("FAILED", 0) + status_counts.get("REJECTED", 0)),
    )
    kpis[3].metric("Stage 3 Rejected Records", components.format_int(len(rej_df)))

    if not summary_df.empty:
        c1, c2 = st.columns(2)
        with c1:
            st.plotly_chart(components.build_etl_status_chart(summary_df), width="stretch")
        with c2:
            st.subheader("Load Status Summary")
            st.dataframe(summary_df, width="stretch", hide_index=True)

    st.subheader("Stage 3 Load History (`load_log`)")
    if not log_df.empty:
        status_options = sorted(log_df["final_load_status"].dropna().unique().tolist())
        selected_log_statuses = st.multiselect(
            "Filter Load History by Status",
            options=status_options,
            default=status_options,
        )
        filtered_log = log_df[log_df["final_load_status"].isin(selected_log_statuses)].copy()
        filtered_log["transformation_run_id"] = filtered_log["transformation_run_id"].fillna(
            "NULL (historical)"
        )
        st.dataframe(filtered_log, width="stretch", hide_index=True)
    else:
        st.info("No entries in `load_log`.")

    st.subheader("Stage 3 Rejected Records (`rejected_records`)")
    if not rej_df.empty:
        st.dataframe(rej_summary_df, width="stretch", hide_index=True)
        st.dataframe(rej_df, width="stretch", hide_index=True)
    else:
        st.success("Zero Stage 3 rejected records in `rejected_records`.")


def main() -> None:
    st.set_page_config(
        page_title="TerraGuide Analytics Reporting Dashboard",
        page_icon="🗺️",
        layout="wide",
        initial_sidebar_state="expanded",
    )

    st.sidebar.title("TerraGuide Analytics")
    st.sidebar.caption("Read-Only SQLite Reporting Dashboard")

    db_path_str = st.sidebar.text_input(
        "SQLite Reporting Database",
        value=str(database.DEFAULT_SQLITE_PATH),
        help="Opened strictly in read-only mode (mode=ro).",
    )
    db_path = Path(db_path_str)

    if st.sidebar.button("Refresh Data", width="stretch"):
        st.cache_data.clear()
        st.rerun()

    selected_page = st.sidebar.radio("Navigation", PAGES)

    st.sidebar.divider()
    st.sidebar.caption("Access Mode: SQLite Read-Only (`mode=ro`)")
    st.sidebar.caption("Operational MongoDB is never queried by this dashboard.")

    st.title("TerraGuide Real Estate Analytics Dashboard")

    status = database.inspect_database_status(db_path)
    if not status.exists:
        st.error(status.error_message or f"SQLite reporting database not found at '{db_path}'.")
        st.info(EMPTY_STATE_MESSAGE)
        return

    if not status.readable:
        st.error(status.error_message or f"Unable to read SQLite reporting database at '{db_path}'.")
        return

    if not status.has_all_required_tables:
        st.error(
            status.error_message
            or f"Required tables are missing in '{db_path}': {', '.join(status.missing_tables)}"
        )
        return

    if status.is_empty and selected_page != "ETL Monitoring & Data Quality":
        st.info(EMPTY_STATE_MESSAGE)
        st.caption(
            "Core reporting tables (`properties`, `buyers`, `transactions`, `integrated_transactions`) "
            "currently contain 0 records. Use the 'ETL Monitoring & Data Quality' view to inspect "
            "any logged load attempts."
        )
        return

    try:
        if selected_page == "Overview":
            _render_overview(db_path)
        elif selected_page == "Property Analytics":
            _render_property_analytics(db_path)
        elif selected_page == "Buyer Analytics":
            _render_buyer_analytics(db_path)
        elif selected_page == "Transaction Analytics":
            _render_transaction_analytics(db_path)
        elif selected_page == "Buyer–Property Integration":
            _render_buyer_property_integration(db_path)
        elif selected_page == "ETL Monitoring & Data Quality":
            _render_etl_monitoring(db_path)
    except database.DashboardDatabaseError as exc:
        st.error(f"Database query error: {exc}")


if __name__ == "__main__":
    main()
