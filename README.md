# Commodities

Monthly excess returns of commodity futures, in two datasets that go back to the early 1970s.

**Replication.** The first dataset replicates the commodity rows of Table 1 in Koijen, Moskowitz, Pedersen and Vrugt (2018) to about 0.1 percentage points a year; the second replicates all 23 commodity portfolios that He, Kelly and Manela (2017) post, with a median gap of 0.3 basis points a month when computed as they do, from log returns plus the riskfree rate (see the [replication notes](docs_src/replication_notes.md#check-against-hkms-posted-data)).

## What you get

| File in `_data/` | Content | Sample |
|---|---|---|
| `ftsfr_commodities_returns.parquet` | 24 S&P GSCI single-commodity indices, which hold one contract at a time | Jan 1970 to Jul 2025 |
| `ftsfr_commodities_hkm_returns.parquet` | 23 commodity portfolios of He, Kelly and Manela (2017), each averaged over the contracts 1 to 4 months from delivery | Feb 1973 to Nov 2026 |

Columns: `unique_id`, `ds` (last trading day of the month) and `y` (return, as a decimal).

## Quickstart

You need [uv](https://docs.astral.sh/uv/getting-started/installation/), a Bloomberg Terminal open on the same computer, and a WRDS account with Datastream futures (`tr_ds_fut`). Keep your WRDS password in `~/.pgpass`.

```bash
git clone https://github.com/ftsfr/commodities.git
cd commodities
cp .env.example .env
```

Set `WRDS_USERNAME` in `.env`, then pull the data and build everything:

```bash
BLOOMBERG_TERMINAL_OPEN=1 uv run --extra bloomberg doit
```

In PowerShell, the last line is `$env:BLOOMBERG_TERMINAL_OPEN=1; uv run --extra bloomberg doit`.

The files are written to `_data/`, and a site with charts and documentation to `docs/index.html`.
Later, `uv run doit` rebuilds from the Bloomberg files in `_data/` without a terminal.

### Check that your data match ours

To match the data used on the current version of the FTSFR website, run:

```bash
uv run chartbook lock --check
```

It compares your files with the hashes in `chartbook.lock`. They match if every line has a ✓: `exact match`, or
`rows match through <date>` if your pull has newer rows. A ✗ names the dates that differ, for example because the source
has revised its data.

## Before you use the data

- **Returns are the futures return alone,** with no interest on collateral. For a total return, add the riskfree rate.
- **Series start at different dates, and some end early.** In the second file, soybeans, wheat, oats and rough rice end in June 2015, lumber in April 2023, and the other CME, NYMEX and COMEX contracts in March 2026.
- **Copper is LME copper in the first file** and COMEX copper in the second.
- **The product names in the second file are inferred from prices,** because the source has only codes.
- **To compare with the data that He, Kelly and Manela post,** use log returns and add the riskfree rate.

## Method

- **GSCI indices:** the index level at the end of the month over that of the month before, minus 1. These are the 24 indices of Koijen, Moskowitz, Pedersen and Vrugt (2018).
- **HKM portfolios:** the equal-weighted return of all contracts that deliver 1 to 4 months after the month of the return. Each return is on a single contract, so none spans a roll.

The notes list every series and compare both datasets with the papers.

## Data sources

- **Bloomberg:** GSCI indices
- **WRDS (LSEG Datastream futures):** contract settlements
- **[Asaf Manela's website](https://asaf.manela.org/papers/hkm/intermediarycapitalrisk/):** posted returns, used only as a check

## References

- He, Z., B. Kelly, and A. Manela (2017). "Intermediary Asset Pricing: New Evidence from Many Asset Classes." *Journal of Financial Economics* 126(1), 1-35.
- Koijen, R., T. Moskowitz, L. Pedersen, and E. Vrugt (2018). "Carry." *Journal of Financial Economics* 127(2), 197-225.
- Yang, F. (2013). "Investment Shocks and the Commodity Basis Spread." *Journal of Financial Economics* 110(1), 164-184.

## More

- [Replication notes](docs_src/replication_notes.md): the method in detail, comparisons with the papers, and limits of the data
- [Changelog](CHANGELOG.md): changes to the data
