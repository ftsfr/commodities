"""Generate interactive HTML charts of the two commodity datasets."""

import sys

sys.path.insert(1, "./src/")

import pandas as pd
import plotly.express as px
from pathlib import Path

import calc_commodities_returns

# Get the project root (one level up from src/)
PROJECT_ROOT = Path(__file__).parent.parent
DATA_DIR = PROJECT_ROOT / "_data"
OUTPUT_DIR = PROJECT_ROOT / "_output"


def generate_cumulative_returns_chart(dataset, title, output_name, names=None):
    """Plot the compounded monthly excess returns of each commodity, from its first month."""
    df = pd.read_parquet(DATA_DIR / f"{dataset}.parquet")

    # Calculate cumulative returns
    df = df.sort_values(["unique_id", "ds"])
    df["cumulative"] = df.groupby("unique_id")["y"].transform(
        lambda x: (1 + x).cumprod()
    )
    df["commodity"] = df["unique_id"].replace(names or {})

    # Create line chart
    fig = px.line(
        df.sort_values(["commodity", "ds"]),
        x="ds",
        y="cumulative",
        color="commodity",
        color_discrete_sequence=px.colors.qualitative.Dark24,
        title=title,
        labels={
            "ds": "Date",
            "cumulative": "Cumulative excess return (1 before each series starts, log scale)",
            "commodity": "Commodity",
        },
    )

    # Update layout
    fig.update_layout(
        template="plotly_white",
        hovermode="x unified",
        yaxis_type="log",
        yaxis_exponentformat="none",
    )

    # Ensure output directory exists
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    # Save chart
    output_path = OUTPUT_DIR / output_name
    fig.write_html(str(output_path))
    print(f"Chart saved to {output_path}")

    return fig


def generate_commodities_cumulative_returns_chart():
    """Chart of the S&P GSCI single-commodity indices."""
    indices = calc_commodities_returns.GSCI_INDICES
    return generate_cumulative_returns_chart(
        dataset="ftsfr_commodities_returns",
        title="Cumulative Excess Returns of S&P GSCI Single-Commodity Indices",
        output_name="commodities_cumulative_returns.html",
        names={
            calc_commodities_returns.series_id(ticker): name
            for ticker, name in indices.items()
        },
    )


def generate_commodities_hkm_cumulative_returns_chart():
    """Chart of the He, Kelly and Manela (2017) commodity portfolios."""
    return generate_cumulative_returns_chart(
        dataset="ftsfr_commodities_hkm_returns",
        title="Cumulative Excess Returns of the HKM (2017) Commodity Portfolios",
        output_name="commodities_hkm_cumulative_returns.html",
    )


if __name__ == "__main__":
    generate_commodities_cumulative_returns_chart()
    generate_commodities_hkm_cumulative_returns_chart()
