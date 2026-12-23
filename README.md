# Commodities

Two datasets of monthly commodity futures returns. Both hold **simple excess returns**: the futures return alone, with no interest on collateral. For a total return, add the riskfree rate of the month.

> **Data built before December 2026 should be rebuilt.** `ftsfr_commodities_returns` left out natural gas, ended with a partial month, and was described as matched to He, Kelly and Manela, which it was not. See [what was wrong](#what-was-wrong-in-earlier-versions).

## Outputs

Both files are in `_data` and have the same columns: `unique_id`, `ds` (last trading day of the month) and `y` (monthly excess return as a decimal, 0.01 is 1%).

| File | What it holds | Series | Rows | Sample |
|---|---|---|---|---|
| `ftsfr_commodities_returns.parquet` | S&P GSCI single-commodity excess return indices, which hold one contract at a time | 24 | 11,908 | Jan 1970 to Jul 2025 |
| `ftsfr_commodities_hkm_returns.parquet` | The commodity portfolios of He, Kelly and Manela (2017), equal-weighted over the contracts 1 to 4 months from delivery | 23 | 12,650 | Feb 1973 to Nov 2026 |

Series start at different dates, and in the second file some end early. The counts are for the futures data pulled from WRDS in December 2026 and the Bloomberg data pulled in 2025. In the WRDS table, the contracts of the US exchanges (CME, NYMEX and COMEX) stop on 3 April 2026, so 13 series of the second file end in March 2026. The ICE contracts continue.

## S&P GSCI single-commodity indices

These are the 24 indices of Koijen, Moskowitz, Pedersen and Vrugt (2018), "Carry", appendix B, table B.3. The indices hold nearby contracts and roll them from the fifth to the ninth business day of the month. An earlier draft of He, Kelly and Manela used the same 24 indices (their footnote 26). The published paper does not.

The return is the index level on the last trading day of the month over that of the month before, minus 1. The last month is kept only if the data reach its last business day.

- **Energy:** Brent crude (`SPGCBRP`), WTI crude (`SPGCCLP`), gasoil (`SPGCGOP`), heating oil (`SPGCHOP`), unleaded gasoline (`SPGCHUP`), natural gas (`SPGCNGP`)
- **Metals:** gold (`SPGCGCP`), silver (`SPGCSIP`), and on the LME aluminum (`SPGCIAP`), copper (`SPGCICP`), lead (`SPGCILP`), nickel (`SPGCIKP`), zinc (`SPGCIZP`)
- **Agriculture:** corn (`SPGCCNP`), wheat (`SPGCWHP`), Kansas wheat (`SPGCKWP`), soybeans (`SPGCSOP`), sugar (`SPGCSBP`), coffee (`SPGCKCP`), cocoa (`SPGCCCP`), cotton (`SPGCCTP`)
- **Livestock:** lean hogs (`SPGCLHP`), live cattle (`SPGCLCP`), feeder cattle (`SPGCFCP`)

The `unique_id` is the ticker with a suffix, e.g. `SPGCGCP Index_PX_LAST_Return`.

**Check:** over the samples of Koijen et al., table 1, the means and standard deviations of all 24 series agree with the paper to about 0.1 percentage points a year.

## HKM commodity portfolios

He, Kelly and Manela (2017, section 3.1) start from the commodities of Yang (2013), form for each "an equal-weighted portfolio of all futures contracts with maturities up to four months", and keep the 23 with at least 25 years of data. We follow the rule with contract settlements from WRDS (LSEG Datastream futures). The code is `src/calc_hkm_commodity_returns.py`.

1. Take the contracts whose delivery month is 1 to 4 months after the month of the return.
2. Each contract's return is its last settlement in the month over its last settlement in the month before, minus 1. It is always the same contract, so no return spans a roll. A contract that expires during the month is held to its last settlement.
3. Average the simple returns with equal weights.

The paper does not say from when the four months are counted. Counting from the month of the return is what reproduces the posted data, for all 23 commodities.

### Cleaning

- Exact duplicate rows and settlements that are not positive are dropped. The only negative WTI price, -37.63 on 2020-04-20, is genuine. The contract settled at 10.01 the next day, its last, so its April return does not depend on the dropped price. The 10.01 is genuine too, and is out of line with the other contracts by a factor of 1.86, just under the threshold of the next rule. Without it, the April 2020 return would be -18.3% and not -28.4%.
- An isolated bad price is dropped: a settlement that is out of line with the other contracts of the same commodity by more than a factor of 2, compared with that contract's usual gap over the 11 settlements around it. A move of the whole curve is not flagged. In the data pulled in January 2026, the rule removes 7 of 3.6 million settlements. Only one affects a return: 461.00 for the January 2026 WTI contract on 2025-12-22, after 56.66. Without the rule, the crude oil return of December 2025 would be +171% and not -2.0%.
- A commodity's last month is dropped unless its data reach the last business day.

`ds` is the last day of the month on which at least two of the commodities settled, because one market can be open on a US holiday. The two datasets have the same `ds` in every shared month except December 2004 (the 31st in the GSCI file, the 30th in this one), so merge them on the month.

### Commodities

| `unique_id` | WRDS `contrcode` | HKM column | First month | Last month |
|---|---|---|---|---|
| `Canola` | 3161 | `Commod_23` | Feb 1980 | Nov 2026 |
| `Cocoa` | 1980 | `Commod_02` | Mar 1974 | Nov 2026 |
| `Coffee` | 2038 | `Commod_10` | Nov 1978 | Nov 2026 |
| `Copper` | 2026 | `Commod_07` | Sep 1988 | Mar 2026 |
| `Corn` | 3247 | `Commod_01` | Feb 1973 | Mar 2026 |
| `Cotton` | 1992 | `Commod_04` | Nov 1978 | Nov 2026 |
| `Crude Oil` | 1986 | `Commod_03` | Apr 1983 | Mar 2026 |
| `Feeder Cattle` | 3250 | `Commod_05` | Aug 1978 | Mar 2026 |
| `Gasoline` | 2032 (unleaded), 2091 (RBOB) | `Commod_17` | Jan 1985 | Mar 2026 |
| `Gold` | 2020 | `Commod_06` | Oct 1978 | Mar 2026 |
| `Heating Oil` | 2029 | `Commod_08` | Dec 1978 | Mar 2026 |
| `Lean Hogs` | 2676 | `Commod_13` | Jun 1974 | Mar 2026 |
| `Live Cattle` | 2675 | `Commod_12` | Feb 1979 | Mar 2026 |
| `Lumber` | 361 | `Commod_11` | Sep 1978 | Apr 2023 |
| `Oats` | 385 | `Commod_14` | Nov 1978 | Jun 2015 |
| `Orange Juice` | 2036 | `Commod_09` | Mar 1974 | Nov 2026 |
| `Palladium` | 2065 | `Commod_15` | Nov 1978 | Mar 2026 |
| `Platinum` | 2074 | `Commod_16` | Mar 1973 | Mar 2026 |
| `Rough Rice` | 379 | `Commod_18` | Sep 1986 | Jun 2015 |
| `Silver` | 2108 | `Commod_20` | Feb 1973 | Mar 2026 |
| `Soybean Meal` | 3256 | `Commod_21` | Mar 1974 | Mar 2026 |
| `Soybeans` | 396 | `Commod_19` | Nov 1978 | Jun 2015 |
| `Wheat` | 430 | `Commod_22` | Nov 1978 | Jun 2015 |

- **Names:** the pulled data has product codes and no names. We inferred the names from prices. For every product but canola, one of its contracts settles exactly at the price of the Bloomberg first generic future of that name on 77% to 100% of days. Canola cannot be checked that way: its name rests on the price level, about 230 Canadian dollars per tonne in December 2005. HKM's columns have no names either. They are in the order of the futures symbols, and the check below confirms each one.
- **Gasoline** is unleaded gasoline until April 2006 and RBOB from May 2006, as in Gorton, Hayashi and Rouwenhorst (2013).
- **Copper** is COMEX copper. In the GSCI dataset it is LME copper.
- **Live cattle** has no return for January 1980.
- **Series that end early:** the WRDS data of soybeans, wheat, oats and rough rice stop in July 2015 under these product codes. To extend them, find the later product codes in `tr_ds_fut.wrds_contract_info`, add them to `product_list` in `src/pull_wrds_futures.py`, and pull again. Lumber stops in May 2023, when its contract was delisted.

### Check against HKM's posted data

`src/validate_hkm_commodities.py` compares our portfolios with the columns HKM posted, from September 1986 to December 2012. It only checks. Nothing in the datasets depends on it.

The posted columns are consistent with the average **log** return of the contracts plus the riskfree rate. Computed that way, our portfolios agree with all 23 columns: the median gap is 0.2 to 0.3 basis points, the rounding of the riskfree rate, and 84% to 100% of months are within 1 basis point. Larger gaps remain in a few months, mostly for gasoline around the change of contract, platinum and palladium. Copper starts in September 1988 in our data, so 24 of its months cannot be compared. The full table is written to `_output/hkm_commodities_validation.csv`.

We publish **simple** returns, because the average log return of several contracts is not the return of a portfolio. The difference in means is large: averaged over the 23 commodities, 38.7 basis points a month for simple returns and 8.3 for log returns, or 30 basis points a month. It ranges from 7 (live cattle and feeder cattle) to 56 (coffee). To compare with HKM's posted data, use log returns and add the riskfree rate.

## What was wrong in earlier versions

These points concern `ftsfr_commodities_returns`. The 11,530 rows that remain from the old file have not changed.

1. **The series were chosen by matching indices to HKM's columns.** Each of HKM's 23 columns was given the most correlated index, however low the correlation. Eight pairs were different commodities, e.g. gasoil with orange juice (correlation 0.11). With 24 indices for 23 columns, natural gas was left out, although the documentation listed it. There is no matching now, and natural gas is in: 378 rows.
2. **The last month was partial.** The 23 rows dated 2025-08-12 held returns over eight trading days. They are gone.
3. **The data was described as matched to HKM's factors.** The indices are not HKM's portfolios. Those are in the new dataset.
4. **The documentation did not say that these are excess returns**, listed AQR and WRDS as sources, and gave Yang (2013) the title of another paper.
5. Code that computed returns across rolls (the change in the price of the generic second contract) was removed. It never fed the published file.

## Requirements

- Bloomberg Terminal, for the GSCI indices
- WRDS account with Datastream futures (`tr_ds_fut`)
- Python 3.12, which uv installs if it is missing

HKM's data, used only for the check, is downloaded by this pipeline from Asaf Manela's site.

## Setup

1. Configure WRDS credentials in `~/.pgpass`
2. Install [uv](https://docs.astral.sh/uv/getting-started/installation/). On the first run it installs Python and every
   package, at the versions in `uv.lock`
3. Run pipeline: `uv run doit`

To pull from Bloomberg, open the Bloomberg Terminal on the same computer and run

```bash
BLOOMBERG_TERMINAL_OPEN=1 uv run --extra bloomberg doit
```

In PowerShell: `$env:BLOOMBERG_TERMINAL_OPEN=1; uv run --extra bloomberg doit`. This overwrites the Bloomberg files in
`_data`. It also installs `xbbg` 0.7.7 and Bloomberg's `blpapi`. Without the setting, `uv run doit` uses the files in
`_data` and does not contact Bloomberg.

WRDS and the data of He, Kelly and Manela are pulled once. To pull them again, run `uv run doit forget` with the name of the
pull task (`uv run doit list` shows the names), and then `uv run doit`.

Run the tests, which need no licensed data, with `uv run python -m pytest tests`.

## References

- He, Z., B. Kelly, and A. Manela (2017). "Intermediary Asset Pricing: New Evidence from Many Asset Classes." *Journal of Financial Economics* 126(1), 1-35.
- Koijen, R., T. Moskowitz, L. Pedersen, and E. Vrugt (2018). "Carry." *Journal of Financial Economics* 127(2), 197-225.
- Yang, F. (2013). "Investment Shocks and the Commodity Basis Spread." *Journal of Financial Economics* 110(1), 164-184.
- Gorton, G., F. Hayashi, and K. G. Rouwenhorst (2013). "The Fundamentals of Commodity Futures Returns." *Review of Finance* 17(1), 35-105.
