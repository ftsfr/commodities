"""
Monthly excess returns of single commodities from S&P GSCI indices.

The 24 indices are those of Koijen, Moskowitz, Pedersen and Vrugt (2018),
"Carry", appendix B, table B.3. Each index holds one futures contract at a time
and rolls it from the fifth to the ninth business day of the month. The indices
are excess return indices: no interest on collateral.
"""

import sys

sys.path.insert(1, "./src/")

import load_futures_data
import chartbook

BASE_DIR = chartbook.env.get_project_root()
DATA_DIR = BASE_DIR / "_data"

# Table B.3 of Koijen et al. (2018). The five industrial metals are LME contracts.
GSCI_INDICES = {
    "SPGCBRP": "Brent Crude Oil",
    "SPGCGOP": "Gasoil",
    "SPGCCLP": "WTI Crude Oil",
    "SPGCHUP": "Unleaded Gasoline",
    "SPGCHOP": "Heating Oil",
    "SPGCNGP": "Natural Gas",
    "SPGCCTP": "Cotton",
    "SPGCKCP": "Coffee",
    "SPGCCCP": "Cocoa",
    "SPGCSBP": "Sugar",
    "SPGCSOP": "Soybeans",
    "SPGCKWP": "Kansas Wheat",
    "SPGCCNP": "Corn",
    "SPGCWHP": "Wheat",
    "SPGCLHP": "Lean Hogs",
    "SPGCFCP": "Feeder Cattle",
    "SPGCLCP": "Live Cattle",
    "SPGCGCP": "Gold",
    "SPGCSIP": "Silver",
    "SPGCIAP": "Aluminum (LME)",
    "SPGCIKP": "Nickel (LME)",
    "SPGCILP": "Lead (LME)",
    "SPGCIZP": "Zinc (LME)",
    "SPGCICP": "Copper (LME)",
}


def series_id(ticker):
    """Return the unique_id of an index, e.g. 'SPGCGCP Index_PX_LAST_Return'."""
    return f"{ticker} Index_PX_LAST_Return"


def wide_to_long_returns(df, columns):
    """Convert a wide table of returns with a Date column to (unique_id, ds, y)."""
    df_long = df[["Date"] + columns].melt(
        id_vars="Date", var_name="unique_id", value_name="y"
    )
    df_long = df_long.rename(columns={"Date": "ds"}).dropna(subset=["y"])
    df_long = df_long.sort_values(["unique_id", "ds"]).reset_index(drop=True)
    return df_long[["unique_id", "ds", "y"]]


def load_commodities_returns(data_dir=DATA_DIR):
    """Compute the monthly excess returns of all 24 GSCI indices."""
    df_return = load_futures_data.load_gsci_data(data_dir=data_dir)
    return wide_to_long_returns(df_return, [series_id(t) for t in GSCI_INDICES])
