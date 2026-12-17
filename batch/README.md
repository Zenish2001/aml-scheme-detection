# `batch`: the Spark side

Everything that needs the whole dataset at once: reading and checking the files, computing features, training and choosing the models, measuring them, and preparing the files the live monitor plays back. Built on Spark 4.0.1 (SQL and MLlib) and TableParser.

Each program is a plain `main`, run from the sbt shell with `batch/runMain aml.batch.<Program>`. They run from the repository root, so paths such as `data/raw/...` work as written, and each one prints what it checked and what it found.

## Run order

Programs further down read what the earlier ones wrote. The first six are all the live dashboard needs.

| # | Program | Reads | Writes | What it reports |
|---|---|---|---|---|
| 1 | `IngestMain` | `data/raw/HI-Small_Trans.csv`, `HI-Small_Patterns.txt` | `data/clean/txns`, `data/clean/usd_rates` | Rows read and rejected (5,078,345 and 0), labels, schemes, exchange rates worked out from the data |
| 2 | `FeaturesMain` | `data/clean/txns` | `data/clean/features` | 29 account and payment features, each checked, laundering against normal |
| 3 | `GraphFeaturesMain` | `data/clean/features` | `data/clean/features_graph` | Loops, reciprocal payments and go-betweens, how often each appears per scheme |
| 4 | `Stage1Main` | `data/clean/features_graph` | `data/models/stage1`, `data/clean/scores` | PR-AUC of logistic regression and two GBT models; alerts at daily budgets; the model against simple rules; feature importances. Saved, with 95% intervals, to `results/stage1.json` |
| 5 | `ModelExportMain` | `data/models/stage1` | `data/models/stage1-trees.txt` | Plain-Scala scores against Spark's (identical to 4.44e-16), time per payment |
| 6 | `ReplayExportMain [dataset]` | `features_graph`, the trees, `rules/reasons.rules` | `data/replay/<dataset>`, `data/models/monitor-settings.txt` | The alert threshold (about 100 alerts a day) and the reasons kept |
| 7 | `RulesMain [file]` | `rules/aml.rules`, scores | | Each hand-written rule on the test days, against the model at the same alert count, and whether 2× is possible at all |
| 8 | `ReasonsMain` | `rules/reasons.rules`, scores | `data/clean/alerts`, `alerts_json` | Each reason's lift; reasons for the top 100 alerts a day |
| 9 | `Stage2Main` | scores, alerts | `data/models/stage2`, `data/clean/scheme_predictions` | Which of 8 schemes: accuracy and macro F1 against always guessing the commonest |
| 10 | `CasesMain` | `features_graph` | `data/clean/cases` | Naming the scheme from a case's shape instead of one payment |
| 11 | `RobustnessMain` | scores | | Each test day on its own, the tail, the midnight pattern, Bitcoin against bank payments |
| 12 | `TransferMain [dataset]` | `data/raw/LI-Small_*` | `data/clean/li-small/...` | The HI-Small model on a dataset it has never seen, without retraining |
| 13 | `FeatureEngineCheckMain [day]` | `features_graph` | | The live FeatureEngine against Spark on every value of a day (16,896,285, all identical) |
| 14 | `EllipticMain` | `data/raw/elliptic/*.csv` | `data/clean/elliptic` | Counts against the published ones; Spark and TableParser readers agree |
| 15 | `EllipticModelMain` | `data/clean/elliptic` | | Illicit F1 on time steps 35-49 (0.825, against 0.788 in the paper) |
| 16 | `EllipticGraphMain` | `data/clean/elliptic` | | Whether our graph features (neighbour counts and neighbour averages) raise PR-AUC on real Bitcoin data, over the local features and over all 165 |
| 17 | `RuleRecallMain [rule]` | `features_graph`, `rules/aml.rules` | | Four versions of the model aimed at recall at one rule's alert count (by default "new payee, over $5,000"), chosen on Sep 6, measured once on the test days, and what it still misses |

The whole HI-Small pipeline takes about 9 minutes on a laptop. Spark is given 6 GB (`-Xmx6g` in `build.sbt`).

## How the data is split

By time, never at random, so the model is always judged on days after the ones it learned from:

| Days (2022) | Use |
|---|---|
| Sep 1-5 | Training |
| Sep 6 | Choosing between models and settings |
| Sep 7-10 | Reporting results (the test days) |
| Sep 11-18 | The tail: 59% laundering, reported apart because it flatters every model |

## Main source files

| File | What it does |
|---|---|
| `Ingest.scala`, `Labels.scala`, `Patterns.scala`, `Rates.scala` | Reading IBM's files with an explicit schema, attaching schemes, exchange rates |
| `Features.scala`, `TransactionFeatures.scala`, `GraphFeatures.scala` | The 34 features, each using only earlier hours |
| `Stage1.scala`, `Stage2.scala` | Model pipelines, PR-AUC, alert budgets |
| `Confidence.scala`, `Results.scala` | Exact PR-AUC, bootstrap and Wilson intervals; writing results to `results/*.json` |
| `RuleColumns.scala` | The rules DSL from `common`, turned into Spark columns |
| `AnalystHours.scala` | Analyst hours needed to find the same laundering as each rule |
| `ModelExport.scala` | Writing the GBT trees as text, for the plain-Scala model |
| `Elliptic.scala`, `EllipticTables.scala`, `EllipticModel.scala`, `EllipticGraph.scala` | The real Bitcoin data: Spark and TableParser readers, models, graph features |

## Tests

`sbt batch/test` runs 62 tests on small hand-made samples in `src/test/resources`, with a local Spark session; no download needed.
