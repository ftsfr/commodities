# %%
"""
# Commodities Returns Summary

This notebook summarizes two datasets of monthly commodity futures returns. Both
hold simple excess returns: no interest on collateral.

- `ftsfr_commodities_returns`: 24 S&P GSCI single-commodity excess return indices,
  from Bloomberg. Each index holds one contract at a time and rolls it.
- `ftsfr_commodities_hkm_returns`: the 23 commodity portfolios of He, Kelly and
  Manela (2017), from contract settlements on WRDS. Each portfolio weights equally
  the contracts 1 to 4 months from delivery.

The sections below describe the first dataset, and the last one compares the two.
"""

# %%
import sys
from pathlib import Path

sys.path.insert(1, "./src/")

import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns
import chartbook

BASE_DIR = chartbook.env.get_project_root()
DATA_DIR = BASE_DIR / "_data"

# %%
"""
## Load Data
"""

# %%
# Load FTSFR dataset
df = pd.read_parquet(DATA_DIR / "ftsfr_commodities_returns.parquet")

print("=== S&P GSCI Single-Commodity Indices ===")
print(f"Shape: {df.shape}")
print(f"Date range: {df['ds'].min()} to {df['ds'].max()}")
print(f"Unique commodities: {df['unique_id'].nunique()}")
print(f"\nCommodities: {sorted(df['unique_id'].unique())}")

# %%
"""
## Summary Statistics
"""

# %%
# Pivot to wide format for statistics
df_wide = df.pivot(index="ds", columns="unique_id", values="y")
print("Commodity Returns Summary Statistics")
print(df_wide.describe().T)

# %%
"""
## Time Series Plot
"""

# %%
fig, ax = plt.subplots(figsize=(14, 8))

for uid in df["unique_id"].unique()[:10]:  # Plot first 10 commodities
    subset = df[df["unique_id"] == uid].sort_values("ds")
    ax.plot(subset["ds"], subset["y"], label=uid, linewidth=0.8, alpha=0.7)

ax.axhline(0, color="black", linewidth=0.8, linestyle="--")
ax.set_xlabel("Date")
ax.set_ylabel("Monthly excess return")
ax.set_title("S&P GSCI Single-Commodity Indices: First 10 by Ticker")
ax.legend(loc="upper right", fontsize=8)
ax.grid(True, alpha=0.3)
plt.tight_layout()
plt.show()

# %%
"""
## Return Distribution
"""

# %%
fig, ax = plt.subplots(figsize=(10, 6))
ax.hist(df["y"], bins=100, alpha=0.7, color="steelblue")
ax.axvline(df["y"].mean(), color="red", linestyle="--", label=f"Mean: {df['y'].mean():.4f}")
ax.set_xlabel("Monthly excess return")
ax.set_ylabel("Frequency")
ax.set_title("Distribution of Monthly Excess Returns")
ax.legend()
plt.tight_layout()
plt.show()

# %%
"""
## Correlation Matrix
"""

# %%
if len(df_wide.columns) > 1:
    corr_matrix = df_wide.corr()

    fig, ax = plt.subplots(figsize=(12, 10))
    sns.heatmap(corr_matrix, annot=False, cmap="coolwarm", center=0, ax=ax,
                xticklabels=True, yticklabels=True)
    ax.set_title("Correlation Matrix: Commodity Returns")
    plt.tight_layout()
    plt.show()

# %%
"""
## Monthly Statistics
"""

# %%
df["ds"] = pd.to_datetime(df["ds"])
df["month"] = df["ds"].dt.to_period("M")

monthly_stats = df.groupby("unique_id")["y"].agg(["mean", "std", "min", "max", "count"])
print("Statistics by Commodity:")
print(monthly_stats.sort_values("mean", ascending=False))

# %%
"""
## Data Quality Check
"""

# %%
print("=== Data Quality ===")
print(f"Missing values: {df['y'].isna().sum()}")
print(f"Infinite values: {(~df['y'].apply(lambda x: -1e10 < x < 1e10)).sum()}")

# Per commodity coverage
coverage = df.groupby("unique_id")["ds"].count()
print(f"\nRecords per commodity:")
print(coverage.sort_values())

# %%
"""
## The HKM Portfolios

The two datasets hold different contracts, so they differ in months when the
futures curve changes shape.
"""

# %%
import calc_commodities_returns

hkm = pd.read_parquet(DATA_DIR / "ftsfr_commodities_hkm_returns.parquet")
print(hkm.groupby("unique_id")["y"].agg(["mean", "std", "min", "max", "count"]))

# %%
# Correlation with the GSCI index of the same commodity, by month
SAME_COMMODITY = {
    "WTI Crude Oil": "Crude Oil",
    "Unleaded Gasoline": "Gasoline",
    "Copper (LME)": "Copper",
}
names = {
    calc_commodities_returns.series_id(ticker): SAME_COMMODITY.get(name, name)
    for ticker, name in calc_commodities_returns.GSCI_INDICES.items()
}
gsci = df.assign(unique_id=df["unique_id"].map(names))
both = gsci.merge(
    hkm.assign(month=hkm["ds"].dt.to_period("M")),
    on=["unique_id", "month"],
    suffixes=("_gsci", "_hkm"),
)
print("Correlation of the two datasets, commodities in both")
print(both.groupby("unique_id")[["y_gsci", "y_hkm"]].corr().iloc[::2, 1].droplevel(1))
