# Data (not committed)

The datasets are too large for Git and have their own licences, so download them yourself. Small hand-made samples used by the tests live in each module's `src/test/resources/`, so `sbt test` needs none of this.

## What to download

| Dataset | Files | Put them in | Needed for |
|---|---|---|---|
| [IBM AML, HI-Small](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml) | `HI-Small_Trans.csv`, `HI-Small_Patterns.txt` | `data/raw/` | Everything on the bank side, and the dashboard |
| IBM AML, LI-Small (same page) | `LI-Small_Trans.csv`, `LI-Small_Patterns.txt` | `data/raw/` | `TransferMain` only (optional) |
| [Elliptic](https://www.kaggle.com/datasets/ellipticco/elliptic-data-set) | `elliptic_txs_features.csv`, `elliptic_txs_classes.csv`, `elliptic_txs_edgelist.csv` | `data/raw/elliptic/` | The Elliptic programs only |

No exchange-rate file is needed: `IngestMain` works the rates out from the data's own 72,170 cross-currency payments (decision 7).

## What the programs create

```
data/
├── raw/        the downloads above
├── clean/      Parquet written by the batch programs (txns, features, features_graph, scores, alerts, cases, elliptic, ...)
├── models/     the Stage 1 and Stage 2 models, stage1-trees.txt, monitor-settings.txt
├── replay/     payments in time order with their features, for the live monitor
└── live/       alerts.jsonl, written by LiveMonitor
```

Everything except `raw/` can be deleted and rebuilt by running the programs again. The columns are described in [docs/data.md](../docs/data.md).
