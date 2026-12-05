# Data licence

The code in this repository is MIT licensed (see `LICENSE`). **No dataset is included.**

The transactions come from IBM's synthetic "Realistic Synthetic Financial Transactions for
Anti-Money Laundering Models" (Altman et al., NeurIPS 2023 Datasets & Benchmarks), distributed on Kaggle
under **CDLA-Sharing-1.0**. Download it yourself and point `AML_DATA_ROOT` at it; see the README.
Anything derived from the data (features, scores, case drafts) that you redistribute carries the
CDLA-Sharing-1.0 terms. The small files under `tests/fixtures/` are hand-made, not dataset rows;
`results/` holds measurements and aggregates, not transactions.
