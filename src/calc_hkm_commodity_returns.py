"""
Monthly excess returns of the 23 commodity portfolios of He, Kelly and Manela (2017).

HKM (section 3.1): "For each commodity, we form an equal-weighted portfolio of all
futures contracts with maturities up to four months." The rule here, for the return
of month t:

1. Take the contracts whose delivery month is 1 to 4 months after month t.
2. A contract's return is its last settlement in month t over its last settlement
   in month t-1, minus 1. The contract is the same in both months, so no return
   spans a roll. A contract that expires during month t is held to its last
   settlement.
3. Average the simple returns with equal weights.

These are excess returns: no interest on collateral. The README describes the
source, the cleaning and the check against HKM's posted series.
"""

import sys

sys.path.insert(1, "./src/")

import numpy as np
import pandas as pd
import chartbook

from load_futures_data import reaches_month_end

BASE_DIR = chartbook.env.get_project_root()
DATA_DIR = BASE_DIR / "_data"

# WRDS product code (contrcode) of each commodity. Gasoline is below.
PRODUCT_CODES = {
    3161: "Canola",
    1980: "Cocoa",
    2038: "Coffee",
    2026: "Copper",
    3247: "Corn",
    1992: "Cotton",
    1986: "Crude Oil",
    3250: "Feeder Cattle",
    2020: "Gold",
    2029: "Heating Oil",
    2676: "Lean Hogs",
    2675: "Live Cattle",
    361: "Lumber",
    385: "Oats",
    2036: "Orange Juice",
    2065: "Palladium",
    2074: "Platinum",
    379: "Rough Rice",
    2108: "Silver",
    3256: "Soybean Meal",
    396: "Soybeans",
    430: "Wheat",
}
# Unleaded gasoline (HU) until April 2006, then RBOB, as Gorton, Hayashi and
# Rouwenhorst (2013) do.
UNLEADED, RBOB = 2032, 2091
FIRST_RBOB_MONTH = pd.Period("2006-05", freq="M")

MAX_MONTHS_TO_DELIVERY = 4

# A settlement is dropped as bad if it is out of line by more than this factor
BAD_PRICE_FACTOR = 2
BAD_PRICE_WINDOW = 11


def flag_bad_prices(df):
    """Flag isolated bad settlements: one contract out of line with its own curve.

    A contract's gap is its log price minus the median log price of the same
    product's contracts on that day. A settlement is bad if its gap is more than
    log(2) from the contract's median gap over the 11 settlements around it. When
    the whole curve moves, the median moves with it and nothing is flagged.
    """
    log_price = np.log(df["settlement"])
    gap = log_price - log_price.groupby([df["product_code"], df["date"]]).transform(
        "median"
    )
    gap = gap.loc[df.sort_values("date").index]
    usual_gap = gap.groupby(df["futcode"]).transform(
        lambda x: x.rolling(BAD_PRICE_WINDOW, center=True, min_periods=1).median()
    )
    return ((gap - usual_gap).abs() > np.log(BAD_PRICE_FACTOR)).reindex(df.index)


def clean_settlements(df):
    """Keep one positive, plausible settlement per contract and day."""
    df = df[df["product_code"].isin([*PRODUCT_CODES, UNLEADED, RBOB])]
    df = df.dropna(subset=["settlement"]).drop_duplicates()
    if df.duplicated(["futcode", "date"]).any():
        raise ValueError("Two different settlements for one contract and day.")
    df = df[df["settlement"] > 0].reset_index(drop=True)
    return df[~flag_bad_prices(df)].reset_index(drop=True)


def parse_delivery_month(contrdate):
    """Convert WRDS contract dates (MMYY) to monthly periods."""
    month = contrdate.str[:2].astype(int)
    year = contrdate.str[2:].astype(int)
    year = year + np.where(year >= 60, 1900, 2000)
    return pd.PeriodIndex.from_fields(year=year, month=month, freq="M")


def calc_contract_returns(df):
    """Return of each contract from month-end to month-end, simple and log.

    Only contracts 1 to 4 months from delivery, counted from the return month, and
    only consecutive calendar months.
    """
    df = df.assign(month=df["date"].dt.to_period("M"))
    df = df.sort_values(["futcode", "date"])
    df = df.groupby(["futcode", "month"], as_index=False).last()

    month_number = df["month"].dt.year * 12 + df["month"].dt.month
    by_contract = df["futcode"]
    price_before = df["settlement"].groupby(by_contract).shift()
    consecutive = month_number.groupby(by_contract).diff() == 1
    df["simple"] = df["settlement"] / price_before - 1
    df["log"] = np.log(df["settlement"] / price_before)

    delivery = parse_delivery_month(df["contrdate"])
    to_delivery = delivery.year * 12 + delivery.month - month_number
    df = df[consecutive & to_delivery.between(1, MAX_MONTHS_TO_DELIVERY)].copy()

    gasoline = df["product_code"].isin([UNLEADED, RBOB])
    use_rbob = df["month"] >= FIRST_RBOB_MONTH
    in_use = ~gasoline | ((df["product_code"] == RBOB) == use_rbob)
    df["commodity"] = df["product_code"].map(PRODUCT_CODES).fillna("Gasoline")
    return df.loc[in_use, ["commodity", "month", "contrdate", "simple", "log"]]


def find_month_ends(df):
    """Last date of each month on which at least two products settled.

    One market alone can settle on a US holiday, e.g. canola on Memorial Day.
    """
    products = df.groupby("date")["product_code"].nunique()
    dates = products[products >= 2].index.to_series()
    return dates.groupby(dates.dt.to_period("M")).max()


def drop_incomplete_last_months(returns, df):
    """Drop a product's last month of data unless it reaches the last business day."""
    names = df["product_code"].map(PRODUCT_CODES).fillna("Gasoline")
    last_date = df["date"].groupby(names).max()
    incomplete = last_date[~last_date.map(reaches_month_end)].dt.to_period("M")
    is_last = returns["month"] == returns["commodity"].map(incomplete)
    return returns[~is_last]


def calc_portfolio_returns(raw):
    """Equal-weighted monthly returns of each commodity: columns simple and log."""
    df = clean_settlements(raw)
    returns = drop_incomplete_last_months(calc_contract_returns(df), df)
    portfolios = returns.groupby(["commodity", "month"], as_index=False)[
        ["simple", "log"]
    ].mean()
    portfolios["date"] = portfolios["month"].map(find_month_ends(df))
    return portfolios


def load_wrds_futures(data_dir=DATA_DIR):
    """Load the daily settlements pulled by pull_wrds_futures.py."""
    return pd.read_parquet(data_dir / "wrds_futures.parquet")


def load_hkm_commodity_returns(data_dir=DATA_DIR):
    """Compute the 23 portfolios in long format (unique_id, ds, y), simple returns."""
    df = calc_portfolio_returns(load_wrds_futures(data_dir))
    df = df.rename(columns={"commodity": "unique_id", "date": "ds", "simple": "y"})
    df = df.sort_values(["unique_id", "ds"]).reset_index(drop=True)
    return df[["unique_id", "ds", "y"]]
