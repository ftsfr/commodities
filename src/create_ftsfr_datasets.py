"""
Create FTSFR-standardized datasets from commodity returns data.

Outputs, both in long format (unique_id, ds, y):
- ftsfr_commodities_returns.parquet: S&P GSCI single-commodity indices
- ftsfr_commodities_hkm_returns.parquet: He, Kelly and Manela (2017) portfolios
"""

import sys

sys.path.insert(1, "./src/")

import calc_commodities_returns
import calc_hkm_commodity_returns
import chartbook

BASE_DIR = chartbook.env.get_project_root()
DATA_DIR = BASE_DIR / "_data"


def main():
    """Create FTSFR datasets from commodity returns."""
    datasets = {
        "ftsfr_commodities_returns": calc_commodities_returns.load_commodities_returns,
        "ftsfr_commodities_hkm_returns": calc_hkm_commodity_returns.load_hkm_commodity_returns,
    }
    for name, load in datasets.items():
        df = load(data_dir=DATA_DIR).dropna()
        df.to_parquet(DATA_DIR / f"{name}.parquet")
        print(f"{name}: {len(df)} rows, {df['unique_id'].nunique()} commodities")
        print(df.groupby("unique_id")["ds"].agg(["min", "max", "count"]).to_string())


if __name__ == "__main__":
    main()
