"""Tests of the return calculations on synthetic prices. They need no licensed data."""

import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

BASE_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BASE_DIR / "src"))

import calc_commodities_returns as gsci  # noqa: E402
import calc_hkm_commodity_returns as hkm  # noqa: E402
import load_futures_data  # noqa: E402

CORN, GOLD, WTI = 3247, 2020, 1986


def contract(product, delivery, prices):
    """Rows of one contract. prices is a Series of settlements by date."""
    delivery = pd.Period(delivery, freq="M")
    return pd.DataFrame(
        {
            "futcode": float(product * 1_000_000 + delivery.year * 100 + delivery.month),
            "date": prices.index,
            "settlement": prices.to_numpy(dtype=float),
            "contrdate": f"{delivery.month:02d}{delivery.year % 100:02d}",
            "product_code": product,
        }
    )


def monthly(start, prices):
    """A daily price that is constant within each month."""
    months = pd.period_range(start, periods=len(prices), freq="M")
    days = pd.bdate_range(months[0].start_time, months[-1].end_time.normalize())
    return pd.Series(dict(zip(months, prices))).reindex(days.to_period("M")).set_axis(days)


def portfolio(*contracts):
    """Portfolio returns by commodity and month."""
    df = hkm.calc_portfolio_returns(pd.concat(contracts, ignore_index=True))
    return df.set_index(["commodity", df["month"].astype(str)])


def test_roll_never_mixes_contracts():
    # The later contract trades at twice the price of the earlier one. Both are flat.
    result = portfolio(
        contract(CORN, "2020-05", monthly("2020-01", [100] * 4)),
        contract(CORN, "2020-09", monthly("2020-01", [200] * 8)),
    )
    assert len(result) == 7
    assert result["simple"].abs().max() == 0


def test_delivery_window_is_one_to_four_months_after_the_return_month():
    # Contract d months from delivery in February 2020 gains d percent
    contracts = [
        contract(
            CORN,
            pd.Period("2020-02", freq="M") + d,
            monthly("2020-01", [100, 100 + d]),
        )
        for d in range(0, 7)
    ]
    result = portfolio(*contracts)
    assert result.loc[("Corn", "2020-02"), "simple"] == pytest.approx(
        np.mean([0.01, 0.02, 0.03, 0.04])
    )


def test_expiring_contract_is_held_to_its_last_settlement():
    # WTI for March delivery stops trading in February
    prices = monthly("2020-01", [50, 60])
    prices = prices[:"2020-02-20"]
    result = portfolio(
        contract(WTI, "2020-03", prices),
        contract(WTI, "2020-04", monthly("2020-01", [50, 55])),
    )
    assert result.loc[("Crude Oil", "2020-02"), "simple"] == pytest.approx(0.15)


def test_no_return_across_a_missing_month():
    prices = monthly("2020-01", [100, 110, 120])
    prices = prices[prices.index.month != 2]
    result = portfolio(
        contract(CORN, "2020-05", prices),
        contract(GOLD, "2020-05", monthly("2020-01", [100, 110, 120])),
    )
    assert "Corn" not in result.index.get_level_values(0)
    assert len(result.loc["Gold"]) == 2


@pytest.mark.parametrize(
    "last_date, complete",
    [
        ("2025-08-12", False),
        ("2025-08-28", False),
        ("2025-08-29", True),  # the 30th and 31st are a weekend
        ("2025-07-31", True),
    ],
)
def test_partial_month(last_date, complete):
    assert load_futures_data.reaches_month_end(pd.Timestamp(last_date)) == complete
    month = last_date[:7]
    prices = monthly("2025-06", [100, 110, 120])[:last_date]
    result = portfolio(
        contract(CORN, "2025-10", prices), contract(GOLD, "2025-10", prices)
    )
    assert (("Corn", month) in result.index) == complete


def test_each_commodity_ends_with_its_own_last_complete_month():
    result = portfolio(
        contract(CORN, "2020-06", monthly("2020-01", [100] * 4)[:"2020-03-10"]),
        contract(GOLD, "2020-06", monthly("2020-01", [100] * 4)),
    )
    assert result.loc["Corn"].index.max() == "2020-02"
    assert result.loc["Gold"].index.max() == "2020-04"


def test_exact_duplicates_do_not_change_the_weights():
    one = contract(CORN, "2020-04", monthly("2020-01", [100, 110]))
    two = contract(CORN, "2020-05", monthly("2020-01", [100, 130]))
    once = portfolio(one, two)
    pd.testing.assert_frame_equal(portfolio(one, one, two), once)
    assert once["simple"].iloc[0] == pytest.approx(0.20)


def test_conflicting_duplicates_raise():
    one = contract(CORN, "2020-04", monthly("2020-01", [100, 110]))
    with pytest.raises(ValueError):
        portfolio(one, one.assign(settlement=101.0))


def curve(paths, deliveries, product=WTI):
    """Contracts of one product, with one price path each over the same days."""
    return pd.concat(
        [contract(product, d, p) for d, p in zip(deliveries, paths)],
        ignore_index=True,
    )


def test_isolated_bad_price_is_removed_even_on_the_last_day_of_a_contract():
    days = pd.bdate_range("2025-11-03", "2025-12-31")
    flat = pd.Series(57.0, index=days)
    expiring = flat[:"2025-12-22"].copy()
    expiring.iloc[-1] = 461.0
    df = curve([expiring, flat, flat + 0.2], ["2026-01", "2026-02", "2026-03"])
    clean = hkm.clean_settlements(df)
    assert len(clean) == len(df) - 1
    assert clean["settlement"].max() < 60
    assert hkm.calc_portfolio_returns(df)["simple"].abs().max() < 1e-9


def test_non_positive_settlements_are_dropped():
    days = pd.bdate_range("2020-12-01", "2020-12-31")
    bad = pd.Series(1880.0, index=days)
    bad["2020-12-18"] = 0.0
    bad["2020-12-21"] = -1.1
    good = pd.Series(1885.0, index=days)
    df = curve([bad, good, good], ["2021-02", "2021-03", "2021-04"], GOLD)
    assert len(hkm.clean_settlements(df)) == len(df) - 2


def test_genuine_moves_are_kept():
    # WTI in April 2020: the front contract fell more than the others
    days = pd.bdate_range("2020-03-31", "2020-04-30")
    front = pd.Series(20.0, index=days)
    front["2020-04-21":] = 10.0
    second = pd.Series(28.0, index=days)
    second["2020-04-21":] = 11.6
    third = pd.Series(32.0, index=days)
    third["2020-04-21":] = 18.7
    df = curve([front[:"2020-04-21"], second, third], ["2020-05", "2020-06", "2020-07"])
    assert len(hkm.clean_settlements(df)) == len(df)

    # The whole curve falls by 60% in a day
    crash = pd.Series(100.0, index=days)
    crash["2020-04-21":] = 40.0
    df = curve([crash, crash + 1, crash + 2], ["2020-05", "2020-06", "2020-07"])
    assert len(hkm.clean_settlements(df)) == len(df)


def test_gasoline_is_unleaded_until_april_2006_then_rbob():
    unleaded = monthly("2006-02", [100, 110, 121, 133.1])
    rbob = monthly("2006-02", [100, 120, 144, 172.8])
    result = portfolio(
        contract(hkm.UNLEADED, "2006-07", unleaded),
        contract(hkm.RBOB, "2006-07", rbob),
    ).loc["Gasoline"]
    assert result["simple"].round(6).to_dict() == {
        "2006-03": 0.1,
        "2006-04": 0.1,
        "2006-05": 0.2,
    }


def test_simple_against_log():
    result = portfolio(
        contract(CORN, "2020-04", monthly("2020-01", [100, 150])),
        contract(CORN, "2020-05", monthly("2020-01", [100, 75])),
    ).loc[("Corn", "2020-02")]
    assert result["simple"] == pytest.approx(0.125)
    assert result["log"] == pytest.approx((np.log(1.5) + np.log(0.75)) / 2)
    assert result["log"] < np.log1p(result["simple"])


def test_date_is_the_last_day_with_two_markets():
    # Only one market is open on the last business day
    full = monthly("2021-04", [100, 110, 120])
    result = portfolio(
        contract(3161, "2021-07", full),
        contract(CORN, "2021-07", full.drop(pd.Timestamp("2021-05-31"))),
    )
    assert result.loc[("Canola", "2021-05"), "date"] == pd.Timestamp("2021-05-28")


def test_wrds_contract_dates():
    result = hkm.parse_delivery_month(pd.Series(["0983", "0131", "1200"]))
    assert result.astype(str).tolist() == ["1983-09", "2031-01", "2000-12"]


def test_gsci_dataset_has_all_indices_and_no_partial_month(tmp_path):
    days = pd.bdate_range("2025-05-30", "2025-08-12")
    level = pd.Series(range(len(days)), index=days) + 100.0
    columns = {f"{t} Index_PX_LAST": level.to_numpy() for t in gsci.GSCI_INDICES}
    # An index that starts later has no return before its second month
    columns["SPGCNGP Index_PX_LAST"] = level.where(days >= "2025-06-10").to_numpy()
    pd.DataFrame({"index": days.date, **columns}).to_parquet(
        tmp_path / "gsci_indices.parquet"
    )
    df = gsci.load_commodities_returns(data_dir=tmp_path)
    assert list(df.columns) == ["unique_id", "ds", "y"]
    assert df["unique_id"].nunique() == 24
    assert df["ds"].max() == pd.Timestamp("2025-07-31")
    gold = df[df["unique_id"] == "SPGCGCP Index_PX_LAST_Return"]
    assert gold["y"].iloc[0] == pytest.approx(level["2025-06-30"] / 100 - 1)
    natural_gas = df[df["unique_id"] == "SPGCNGP Index_PX_LAST_Return"]
    assert natural_gas["ds"].tolist() == [pd.Timestamp("2025-07-31")]


def test_published_hkm_file_holds_simple_returns(tmp_path):
    # Corn: one contract gains 50%, the other loses 25%. The log average is 0.06.
    raw = pd.concat(
        [
            contract(CORN, "2020-04", monthly("2020-01", [100, 150])),
            contract(CORN, "2020-05", monthly("2020-01", [100, 75])),
            contract(GOLD, "2020-04", monthly("2020-01", [100, 100])),
        ],
        ignore_index=True,
    )
    raw.to_parquet(tmp_path / "wrds_futures.parquet")
    result = hkm.load_hkm_commodity_returns(data_dir=tmp_path)
    assert list(result.columns) == ["unique_id", "ds", "y"]
    y = result.set_index("unique_id")["y"]
    assert y["Corn"] == pytest.approx(0.125)
    assert y["Gold"] == 0
