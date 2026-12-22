"""
Check our HKM portfolios against the commodity columns HKM posted.

HKM's posted columns are consistent with average LOG returns plus the riskfree rate,
so this compares the log version of our portfolios with Commod_xx minus rf. It is a
check only: nothing in the datasets depends on it.

HKM post the columns without names. They are in the order of the futures symbols.
"""

import sys

sys.path.insert(1, "./src/")

import pandas as pd
import calc_hkm_commodity_returns
from extract_hkm_cmdty import extract_hkm_cmdty
import chartbook

BASE_DIR = chartbook.env.get_project_root()
DATA_DIR = BASE_DIR / "_data"
OUTPUT_DIR = BASE_DIR / "_output"

HKM_COLUMNS = {
    "Commod_01": "Corn",
    "Commod_02": "Cocoa",
    "Commod_03": "Crude Oil",
    "Commod_04": "Cotton",
    "Commod_05": "Feeder Cattle",
    "Commod_06": "Gold",
    "Commod_07": "Copper",
    "Commod_08": "Heating Oil",
    "Commod_09": "Orange Juice",
    "Commod_10": "Coffee",
    "Commod_11": "Lumber",
    "Commod_12": "Live Cattle",
    "Commod_13": "Lean Hogs",
    "Commod_14": "Oats",
    "Commod_15": "Palladium",
    "Commod_16": "Platinum",
    "Commod_17": "Gasoline",
    "Commod_18": "Rough Rice",
    "Commod_19": "Soybeans",
    "Commod_20": "Silver",
    "Commod_21": "Soybean Meal",
    "Commod_22": "Wheat",
    "Commod_23": "Canola",
}


def compare(portfolios, hkm):
    """One row per commodity: gaps between our log returns and HKM's, in basis points."""
    wide = portfolios.assign(yyyymm=portfolios["month"].dt.strftime("%Y%m")).pivot(
        index="yyyymm", columns="commodity", values=["simple", "log"]
    )
    rows = []
    for column, commodity in HKM_COLUMNS.items():
        posted = hkm[column] - hkm["rf"]
        df = pd.DataFrame(
            {
                "simple": wide["simple"][commodity],
                "log": wide["log"][commodity],
                "posted": posted,
            }
        ).dropna()
        gap = (df["log"] - df["posted"]).abs() * 1e4
        rows.append(
            {
                "column": column,
                "commodity": commodity,
                "months_posted": len(posted),
                "months_compared": len(df),
                "median_gap_bp": gap.median(),
                "share_within_1bp": (gap < 1).mean(),
                "months_over_100bp": (gap > 100).sum(),
                "mean_simple_bp": df["simple"].mean() * 1e4,
                "mean_log_bp": df["log"].mean() * 1e4,
                "mean_posted_bp": df["posted"].mean() * 1e4,
            }
        )
    return pd.DataFrame(rows)


if __name__ == "__main__":
    portfolios = calc_hkm_commodity_returns.calc_portfolio_returns(
        calc_hkm_commodity_returns.load_wrds_futures(DATA_DIR)
    )
    table = compare(portfolios, extract_hkm_cmdty(DATA_DIR))
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    table.to_csv(OUTPUT_DIR / "hkm_commodities_validation.csv", index=False)
    print("Mean log excess return of our portfolios against HKM's Commod_xx - rf")
    print(table.round(3).to_string(index=False))
    means = table[["mean_simple_bp", "mean_log_bp", "mean_posted_bp"]].mean()
    print("\nAverage over commodities, basis points a month:")
    print(means.round(1).to_string())
