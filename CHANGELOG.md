# Changelog

## December 2026

Data built before December 2026 should be rebuilt.

These points concern `ftsfr_commodities_returns`. The 11,530 rows that remain from the old file have not changed.

1. **The series were chosen by matching indices to HKM's columns.** Each of HKM's 23 columns was given the most correlated index, however low the correlation. Eight pairs were different commodities, e.g. gasoil with orange juice (correlation 0.11). With 24 indices for 23 columns, natural gas was left out, although the documentation listed it. There is no matching now, and natural gas is in: 378 rows.
2. **The last month was partial.** The 23 rows dated 2025-08-12 held returns over eight trading days. They are gone.
3. **The data was described as matched to HKM's factors.** The indices are not HKM's portfolios. Those are in the new dataset.
4. **The documentation did not say that these are excess returns**, listed AQR and WRDS as sources, and gave Yang (2013) the title of another paper.
5. Code that computed returns across rolls (the change in the price of the generic second contract) was removed. It never fed the published file.
