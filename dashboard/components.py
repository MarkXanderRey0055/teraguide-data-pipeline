"""Formatting helpers and reusable Plotly chart components for TerraGuide Dashboard."""

from __future__ import annotations

import math
from typing import Any

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go

TERRAGUIDE_PALETTE: list[str] = [
    "#0F766E",  # Deep Teal
    "#0369A1",  # Ocean Blue
    "#14B8A6",  # Bright Teal
    "#D97706",  # Warm Amber
    "#475569",  # Slate
    "#DC2626",  # Alert Red
]


def format_php(value: int | float | None, *, decimals: int = 2) -> str:
    """Format a numeric monetary value in Philippine pesos (₱) without altering source values."""
    if value is None:
        return "—"
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return "—"
    if math.isnan(numeric) or math.isinf(numeric):
        return "—"
    return f"₱{numeric:,.{decimals}f}"


def format_int(value: int | float | None) -> str:
    """Format an integer count with thousands separators."""
    if value is None:
        return "0"
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return "0"
    if math.isnan(numeric):
        return "0"
    return f"{int(round(numeric)):,}"


def clean_category_series(series: pd.Series) -> pd.Series:
    """Normalize null or blank categorical values to 'Unspecified' for readable charts."""
    return (
        series.fillna("Unspecified")
        .astype(str)
        .str.strip()
        .replace("", "Unspecified")
    )


def _apply_layout(fig: go.Figure, title: str, *, xaxis_title: str = "", yaxis_title: str = "") -> go.Figure:
    fig.update_layout(
        title={"text": title, "font": {"size": 16}},
        xaxis_title=xaxis_title,
        yaxis_title=yaxis_title,
        margin={"l": 20, "r": 20, "t": 50, "b": 20},
        template="plotly_white",
        legend={"orientation": "h", "yanchor": "bottom", "y": -0.25, "xanchor": "left", "x": 0},
    )
    return fig


def build_category_bar_chart(
    df: pd.DataFrame,
    column: str,
    title: str,
    *,
    x_label: str = "Category",
    y_label: str = "Records",
    horizontal: bool = False,
) -> go.Figure:
    """Build a count distribution bar chart from a DataFrame column."""
    counts = (
        clean_category_series(df[column])
        .value_counts()
        .reset_index()
    )
    counts.columns = [column, "count"]
    if horizontal:
        counts = counts.sort_values("count", ascending=True)
        fig = px.bar(
            counts,
            x="count",
            y=column,
            orientation="h",
            text="count",
            color_discrete_sequence=[TERRAGUIDE_PALETTE[0]],
        )
        return _apply_layout(fig, title, xaxis_title=y_label, yaxis_title=x_label)

    fig = px.bar(
        counts,
        x=column,
        y="count",
        text="count",
        color_discrete_sequence=[TERRAGUIDE_PALETTE[0]],
    )
    return _apply_layout(fig, title, xaxis_title=x_label, yaxis_title=y_label)


def build_avg_price_by_category_chart(
    df: pd.DataFrame,
    group_col: str,
    value_col: str,
    title: str,
    *,
    group_label: str = "Location",
    value_label: str = "Average Price (₱)",
) -> go.Figure:
    """Build an average monetary value bar chart grouped by a categorical column."""
    working = df[[group_col, value_col]].copy()
    working[group_col] = clean_category_series(working[group_col])
    working[value_col] = pd.to_numeric(working[value_col], errors="coerce")
    grouped = (
        working.dropna(subset=[value_col])
        .groupby(group_col, as_index=False)[value_col]
        .mean()
        .sort_values(value_col, ascending=False)
    )
    fig = px.bar(
        grouped,
        x=group_col,
        y=value_col,
        color_discrete_sequence=[TERRAGUIDE_PALETTE[1]],
    )
    fig.update_yaxes(tickprefix="₱", tickformat=",.0f")
    return _apply_layout(fig, title, xaxis_title=group_label, yaxis_title=value_label)


def build_numeric_histogram(
    df: pd.DataFrame,
    column: str,
    title: str,
    *,
    x_label: str,
    currency: bool = True,
) -> go.Figure:
    """Build a numeric histogram for prices or budgets."""
    values = pd.to_numeric(df[column], errors="coerce").dropna()
    plot_df = pd.DataFrame({column: values})
    fig = px.histogram(
        plot_df,
        x=column,
        nbins=min(20, max(5, len(plot_df))),
        color_discrete_sequence=[TERRAGUIDE_PALETTE[2]],
    )
    if currency:
        fig.update_xaxes(tickprefix="₱", tickformat=",.0f")
    return _apply_layout(fig, title, xaxis_title=x_label, yaxis_title="Count")


def build_monthly_transaction_trend_chart(df: pd.DataFrame) -> go.Figure | None:
    """Build a monthly transaction volume & count chart using usable dates."""
    if df.empty:
        return None
    working = df.copy()
    date_series = (
        working["completedAt"]
        .fillna(working["createdAt"])
        .fillna(working["updatedAt"])
    )
    parsed = pd.to_datetime(date_series, errors="coerce", utc=True)
    working["month"] = parsed.dt.strftime("%Y-%m")
    working["amount_num"] = pd.to_numeric(working["amount"], errors="coerce").fillna(0.0)
    valid = working.dropna(subset=["month"])
    if valid.empty:
        return None

    monthly = (
        valid.groupby("month", as_index=False)
        .agg(transaction_count=("_id", "count"), transaction_volume=("amount_num", "sum"))
        .sort_values("month")
    )
    fig = go.Figure()
    fig.add_trace(
        go.Bar(
            x=monthly["month"],
            y=monthly["transaction_volume"],
            name="Transaction Volume (₱)",
            marker_color=TERRAGUIDE_PALETTE[0],
            yaxis="y",
        )
    )
    fig.add_trace(
        go.Scatter(
            x=monthly["month"],
            y=monthly["transaction_count"],
            name="Transaction Count",
            mode="lines+markers",
            line={"color": TERRAGUIDE_PALETTE[3], "width": 3},
            yaxis="y2",
        )
    )
    fig.update_layout(
        title={"text": "Monthly Transaction Volume and Count", "font": {"size": 16}},
        template="plotly_white",
        xaxis_title="Month",
        yaxis={"title": "Volume (₱)", "tickprefix": "₱", "tickformat": ",.0f"},
        yaxis2={
            "title": "Transactions",
            "overlaying": "y",
            "side": "right",
            "showgrid": False,
            "dtick": 1,
        },
        margin={"l": 20, "r": 20, "t": 50, "b": 20},
        legend={"orientation": "h", "yanchor": "bottom", "y": -0.28, "xanchor": "left", "x": 0},
    )
    return fig


def build_budget_vs_property_price_chart(df: pd.DataFrame) -> go.Figure | None:
    """Compare buyer budget range (min/max) against matched property price on integrated_transactions."""
    if df.empty:
        return None
    working = df[
        ["_id", "property_name", "buyer_budgetMin", "buyer_budgetMax", "property_price", "amount"]
    ].copy()
    for col in ("buyer_budgetMin", "buyer_budgetMax", "property_price", "amount"):
        working[col] = pd.to_numeric(working[col], errors="coerce")
    working["label"] = (
        working["_id"].astype(str)
        + " ("
        + working["property_name"].fillna("Property").astype(str).str.slice(0, 18)
        + ")"
    )
    fig = go.Figure()
    fig.add_trace(
        go.Bar(
            name="Buyer Budget Min",
            x=working["label"],
            y=working["buyer_budgetMin"],
            marker_color="#94A3B8",
        )
    )
    fig.add_trace(
        go.Bar(
            name="Buyer Budget Max",
            x=working["label"],
            y=working["buyer_budgetMax"],
            marker_color=TERRAGUIDE_PALETTE[1],
        )
    )
    fig.add_trace(
        go.Bar(
            name="Matched Property Price",
            x=working["label"],
            y=working["property_price"],
            marker_color=TERRAGUIDE_PALETTE[0],
        )
    )
    fig.add_trace(
        go.Scatter(
            name="Transaction Amount",
            x=working["label"],
            y=working["amount"],
            mode="markers",
            marker={"color": TERRAGUIDE_PALETTE[3], "size": 10, "symbol": "diamond"},
        )
    )
    fig.update_layout(barmode="group")
    fig.update_yaxes(tickprefix="₱", tickformat=",.0f")
    return _apply_layout(
        fig,
        "Buyer Budget Range vs. Matched Property Price",
        xaxis_title="Integrated Transaction",
        yaxis_title="Amount (₱)",
    )


def build_etl_status_chart(summary_df: pd.DataFrame) -> go.Figure:
    """Build a bar chart of ETL load_log entries by final_load_status."""
    color_map: dict[str, str] = {
        "SUCCESS": "#0F766E",
        "FAILED": "#DC2626",
        "REJECTED": "#D97706",
    }
    colors = [color_map.get(s, "#475569") for s in summary_df["final_load_status"]]
    fig = go.Figure(
        data=[
            go.Bar(
                x=summary_df["final_load_status"],
                y=summary_df["run_entries"],
                text=summary_df["run_entries"],
                marker_color=colors,
            )
        ]
    )
    return _apply_layout(
        fig,
        "ETL Load Log Entries by Status",
        xaxis_title="Final Load Status",
        yaxis_title="Log Entries",
    )
