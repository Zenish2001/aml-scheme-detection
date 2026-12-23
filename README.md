# AML Scheme Detection

[![CI](https://github.com/Zenish2001/aml-scheme-detection/actions/workflows/ci.yml/badge.svg)](https://github.com/Zenish2001/aml-scheme-detection/actions/workflows/ci.yml)

**A real-time transaction-monitoring system for anti-money-laundering (AML) compliance, written entirely in Scala, with Apache Spark for the batch side and Akka for the live side.**

Money launderers move dirty money through chains of accounts until it looks clean, and they tend to follow recognizable shapes: one account spreading money to many (**fan-out**), many paying one (**fan-in**), money going round a loop (**cycle**), and five more. This system finds those shapes in millions of payments. It flags laundering, names the scheme, gives a reason for every alert, groups related alerts into cases with SAR-style summaries, and does all of this live, one payment at a time, without Spark.

A solo project by Zenish Borad, built while taking CSYE 7200 Big-Data Systems Engineering Using Scala (Fall 2026, Prof. Robin Hillyard).

**Status:** milestones M1–M5 are done and released (`v0.1-ingest` to `v0.5-live-monitor`), plus the "if I finish on time" extras: analyst hours, SAR-style summaries, a rule-engine actor, live features identical to Spark, checking your own file, analyst triage, an analyst console in four views (live monitor, alerts, cases, results), a GNN baseline, SAR narratives from a free local model, and exact explanations of every alert. Remaining: M6, the write-up and demo.

![The live monitor view after replaying all of HI-Small's test days: 1.8 million payments, 335 alerts, 88.7% labelled laundering](docs/console-live.png)

**Contents:** [Results](#headline-results-hi-small-test-days-sep-710-never-seen-in-training) · [Dashboard](#the-live-dashboard) · [Acceptance criteria](#acceptance-criteria-from-the-proposal) · [Data](#data) · [Limits](#limits) · [How it works](#how-it-works) · [Run it](#run-it) · [Documentation](#documentation) · [Acknowledgements](#acknowledgements)

## Quick start

```bash
sbt test                                  # 149 tests, no data needed
make help                                 # one command per stage, and `make reproduce` for all of it
```

With HI-Small downloaded into `data/raw/` (see [data/README.md](data/README.md)), the shortest path to the live dashboard is six batch programs, then the monitor. In the sbt shell:

```
batch/runMain aml.batch.IngestMain
batch/runMain aml.batch.FeaturesMain
batch/runMain aml.batch.GraphFeaturesMain
batch/runMain aml.batch.Stage1Main
batch/runMain aml.batch.ModelExportMain
batch/runMain aml.batch.ReplayExportMain
monitor/runMain aml.monitor.LiveDashboard
```

Then open http://127.0.0.1:8090.

## Headline results (HI-Small test days, Sep 7–10, never seen in training)

| | Result |
|---|---|
| Precision of the top 100 alerts a day | **84.5%** (95% interval 80.6–87.7%; 82–87% on every single day) |
| PR-AUC | **0.274** (95% interval 0.253–0.296; random guessing: 0.001) |
| Graph neural network (GNN) on the same days | PR-AUC 0.296 ± 0.028 over 5 seeds, against 0.274 for the trees, but no better than the same network without the graph (0.311); 79.8% precision at 100 alerts a day against the trees' 84.5% (decisions 61, 63) |
| Live monitor | **150,535 payments/s**, **2.8 µs** per decision (4.2 µs at the 99th percentile) |
| Live alerts | 83 a day, **88.7%** real laundering, grouped into 89 cases |
| Analyst hours against the rules | **64–96% fewer** hours to find the same laundering |
| Plain-Scala model against Spark | identical to 4.44e-16 on 18,344 payments |
| Alert explanations | every alert's score split exactly into each input's share (TreeSHAP in plain Scala): the shares add up to the score to 2.7e-14, match brute-force Shapley values, and take about 2.3 ms an alert (decision 64) |
| Live features against Spark | identical in all 16,896,285 values of a day |
| SAR narratives from a free local model | **89 of 89** pass every fact check (each account, amount, date and payment method in the case); the checker catches 801 of 801 planted errors (decision 62). On 80 cases from LI-Small, never used for tuning: **79 of 80** pass, and the one failure (a miscopied account ID) is caught (decision 63). With each case's model drivers added (decision 64): 86 of 89 pass and 890 of 890 planted errors are caught |
| Elliptic (real Bitcoin), illicit F1 | **0.825** against 0.788 in the original paper |
| LI-Small, a dataset never seen | 44.0% of the top 25 alerts a day are laundering, without retraining |

Every Stage 1 figure above is written by the run itself to [`results/stage1.json`](results/stage1.json), with the commit it ran from and a 95% interval (bootstrap for PR-AUC, Wilson for precision; decision 60). PR-AUC is computed exactly; Spark's own evaluator bins scores and gives 0.269. Spark's sampling depends on how the data is split into partitions, so writing the same features out again can move results: one such run gave PR-AUC 0.253 and 76.3% precision at 100 alerts a day, inside the interval above (decision 59). The precision and ranking criteria below are met in both.

## The live dashboard

`monitor/runMain aml.monitor.LiveDashboard`, then open http://127.0.0.1:8090.

An analyst's console, served by Akka HTTP, with alerts pushed as server-sent events. Four views:

- **Live monitor:** pause (space), speed, and an alert threshold you can drag while it runs, showing what the new threshold gives (alerts a day, % labelled laundering); the stream's state (connecting, paused, finished, connection lost); live figures with sparklines; a seismograph of the last minute; the latest alerts as a table (time, amount in USD, rail, accounts, score, reason codes); the model against the rules; the proposal's targets checked live; and the pipeline at work.
- **Alerts:** the queue, sorted and filtered by score, day, amount, rail, scheme label and reason code. Each alert opens with its evidence kept separate: the transaction, the model's reason codes (with their lift) and the inputs that raised its score most (exact Shapley values from the trees, shown as how much each multiplied the odds), the hand-written rules it also matches, and the accounts' activity before it, each feature with its time window (24 hours or 7 days, past payments only). The simulation's label is shown apart, as an answer key, and an unknown scheme is said to be unknown. A score is presented as a signal for review, never as proof.
- **Cases:** alerts sharing an account within 3 days. Click an account in the network to trace the money into and out of it; a timeline and a table of payments in time order show where each payment went next. The case's total, dates, rails, likely shape, reason codes and the model's leading drivers are summarised, with a warning when there are too few payments to name a scheme. The SAR-style summary is marked as a draft for analyst review, ready to copy or download; **Write with local model** has a free open-source model on your own machine write the narrative, kept only if every account, amount, date and payment method in it checks out against the case (decision 62).
- **Results:** the measured results (precision at daily alert budgets, PR-AUC, model against rules at equal volume, per-scheme results and confusions, live latency, LI-Small, Elliptic), each chart labelled with its dataset and time split, targets shown apart from measurements, and metrics that were never recorded marked so.
- **Review:** escalate, dismiss or mark reviewed (`e`, `d`, `r`), with a note; `j`/`k` move through the queue; `1`–`4` switch views; export the decisions as CSV. Account lookup (`/`) shows every alert that touched an account.
- **Your file:** drop any CSV in IBM's format; all 34 features are computed live, with no Spark.
- The data is labelled as simulated on every view. Light (default) and dark themes, with large, high-contrast type; works on a phone.
- The look: a honeydew page with navy text, steel blue for the model and red for laundering in the light theme, and a deep navy dark theme. Sora for headings and figures, IBM Plex Sans for text, and IBM Plex Mono only for amounts and account IDs.

| Alerts | Cases | Results |
|---|---|---|
| [![The alert queue, all 335 alerts, with a $9,594 ACH alert open beside it](docs/console-alerts.png)](docs/console-alerts.png) | [![The case list, largest first, with the 21-alert cycle case open](docs/console-cases.png)](docs/console-cases.png) | [![Measured results against the proposal's targets](docs/console-results.png)](docs/console-results.png) |
| [![What raised the $9,594 alert's score most: the payment method (ACH, ×37.0 odds), 4 currencies used by the sender in 24 hours (×13.9) and no earlier payments to this receiver in 7 days (×3.6)](docs/console-alert-drivers.png)](docs/console-alert-drivers.png) | [![What raised the model's scores most across the 21-alert cycle case: the payment method in 21 of 21 alerts, the receiver paying the sender back within 7 days in 20](docs/console-case-drivers.png)](docs/console-case-drivers.png) | |

Screenshots from a full replay of HI-Small's test days (Sep 7–10), at 100,000 payments a second, with one alert and one case open. The second row shows each one's drivers: the inputs that raised the score most, each as its exact share of the score (decision 64). Click one to see it full size.

The API, the actors and the keyboard shortcuts are in [monitor/README.md](monitor/README.md).

**A three-minute demo:** let the replay run and watch the figures fill in; drag the threshold and see precision and alerts a day change; open an alert from the feed and read its evidence, source by source; escalate it; open its case, click an account to trace the money, and download the SAR draft; filter the alert queue by rail or reason code; open Results to show what was measured against the targets; finally upload a CSV of your own and watch it scored with features computed live.

## Acceptance criteria from the proposal

Each is a number I said I would measure and report, met or not. Two targets were revised after measuring showed the originals could not be reached on this data; the reasons are in decision 56, and the original targets are named in the rows. Sources are in [docs/decisions.md](docs/decisions.md).

| Criterion | Target | Result | |
|---|---|---|---|
| Live-monitor latency | 95% within 50 ms | 4.2 µs at the 99th percentile (scoring and explaining) | ✅ |
| Alert precision | ≥ 10% of the top 100 daily alerts | 84.5% | ✅ |
| Model against rules | 2× the laundering at the same alert volume, wherever 2× is possible (revised, decision 56) | 3.1×, 5.1× and 12.1× for 3 of the 4 rules where 2× is possible; 1.48× against "new payee, over $5,000" (decision 54), unchanged by four versions of the model aimed at that rule (decision 57). The broadest rule already catches 52.0%, so no model can pass 1.92× there, and it is left out | ⚠️ partly |
| Analyst workload | ≥ 30% fewer hours than the rules | 64–96% fewer, against every rule (decision 42) | ✅ |
| Stage 1 ranking | PR-AUC ≥ 25% over logistic regression | 0.269 against 0.098 on the test days, 174% higher (both from Spark's evaluator, [`results/stage1.json`](results/stage1.json)) | ✅ |
| Scheme classification | macro F1 ≥ majority baseline + 0.2 | 0.315 against about 0.04 for always guessing the commonest scheme; 0.938 when named from case shapes | ✅ |
| Case reports | 95% within 2 s | 54.9 µs at the 95th percentile | ✅ |
| Real-data check | our graph features capture what Elliptic's own neighbour features add (revised from +10% PR-AUC, decision 56) | 111% of it, from the edge list alone: PR-AUC 0.792 with ours against 0.791 with Elliptic's. The original +10% was not possible on this data: all neighbour information together adds only 1.4% (decision 55) | ✅ |
| Batch throughput | HI-Small end to end < 20 min | about 9 min, adding up each program's run time | ✅ |
| Data validation | every row counted | 5,078,345 read, 0 rejected | ✅ |
| Rule changes | no recompilation | rules are read from `rules/*.rules` on every run | ✅ |
| Testing | every feature, rule and actor tested in CI | 165 tests (62 batch, 46 common, 41 monitor, 16 GNN), all passing | ✅ |

**What didn't work, and why.** On Elliptic, a transaction's neighbours add little: Elliptic's own aggregated features raise PR-AUC by only 1.4% over the local ones, so the proposal's +10% could not be reached by any neighbour feature; ours recover all of that 1.4%, and the target was revised to say so (decision 56). Against rules, the model still falls short of 2× against "new payee, over $5,000" (1.48×), and four versions aimed at that rule did not change it: 73% of what it misses is $5,000 or less and 79% belongs to no listed scheme, so it looks like ordinary payments (decision 57); against the broadest rule 2× is arithmetic, not modelling: a rule that already catches over half the laundering leaves no room for it. The simulator never moves money between bank rails and Bitcoin, so the planned cross-rail analysis became a finding: Bitcoin laundering is a blind spot (0 of 22 caught), and a real system would need one model per rail (decisions 35 and 52).

## Limits

- **The bank data is simulated.** IBM's payments come from a simulator, which is what makes the scheme labels possible. Real bank data is private, so precision on a real bank's payments is not measured here. Elliptic is the check on real transactions.
- **An alert is a prompt for review, not proof.** A score says a payment looks like laundering seen in training. Every alert shows its evidence so an analyst can judge it.
- **Bitcoin is a blind spot for the bank model.** It caught 0 of 22 Bitcoin laundering payments, because the simulator never moves money between bank rails and Bitcoin (decisions 35 and 52).
- **A narrative that passes the checks can still be a poor one.** The checker proves every stated fact is in the case (801 of 801 planted errors caught, decision 62); it can't judge whether the model described the pattern well, so an analyst reads every draft.
- **A driver explains the model, not the money.** It says which inputs moved this payment's score, measured against the training payments the trees saw; it doesn't say an input causes laundering, and inputs that move together can share credit unevenly (decision 64).
- **Results move a little between runs.** Spark's sampling depends on how the Parquet files are partitioned, so rewriting identical features moved PR-AUC from 0.269 to 0.253 (decision 59). That is about as large as the test days' own sampling uncertainty (95% interval 0.253–0.296), so differences under about 0.02 shouldn't be read as real.

## Data

| Dataset | What it is | Size | Labels |
|---|---|---|---|
| [IBM HI-Small](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml) | Simulated bank payments in 15 currencies | 5,078,345 payments | 5,177 laundering (0.1%), 3,209 with their scheme |
| IBM LI-Small | A separate simulator run, rarer laundering | 6,924,049 payments | 1 in 1,942 laundering |
| [Elliptic](https://www.kaggle.com/datasets/ellipticco/elliptic-data-set) | Real Bitcoin transactions | 203,769 transactions, 234,355 payments | 4,545 illicit, 42,019 licit |

Real bank data is private and almost never says which scheme a laundering payment belongs to; the simulator records both. Elliptic checks that the methods work on real transactions. Exchange rates come from the data's own 72,170 cross-currency payments, because the simulator uses fixed 2020 rates (decision 7).

## How it works

```mermaid
flowchart LR
  subgraph Batch["Batch, with Spark"]
    I[IngestMain<br/>check, label, US dollars] --> F[FeaturesMain<br/>29 account features]
    F --> G[GraphFeaturesMain<br/>loops, go-betweens]
    G --> S1[Stage1Main<br/>120 gradient-boosted trees]
    S1 --> R[ReasonsMain<br/>rules DSL, lift]
    S1 --> S2[Stage2Main<br/>which of 8 schemes]
  end
  subgraph Live["Live, without Spark"]
    X[ModelExportMain<br/>trees to text] --> M[LiveMonitor / LiveDashboard<br/>Akka Streams, FeatureEngine]
    M --> RE[RuleEngine actor]
    M --> CK[CaseKeeper actor<br/>cases, SAR summaries]
  end
  subgraph Real["Real data"]
    E[EllipticMain<br/>TableParser + Spark] --> EM[EllipticModelMain]
  end
  S1 --> X
```

- **Ingest:** IBM files read with an explicit schema (two columns are both called "Account"); bad rows counted, not dropped. Elliptic's label and edge files parsed into case classes with TableParser, cross-checked against Spark.
- **Features:** 34 per payment, each using only earlier hours, so nothing leaks from the future: the sender's and receiver's last 24 hours, payee history, pass-through timing, and graph paths (reciprocal payments, 3-step loops, scatter-gather go-betweens) in the 7 days before.
- **Split by time:** train Sep 1–5, choose on Sep 6, report on Sep 7–10.
- **Rules DSL:** `rule "New payee, over $5,000": pairPayments7d == 0 and amountPaidUsd > 5000`, parsed with parser combinators, evaluated as a Spark column in batch and in plain Scala live; a test checks they always agree.
- **Reasons:** rules too, each shown only if its lift on the training days is at least 1.5×.

## Run it

You need JDK 17 and sbt (or IntelliJ IDEA with the Scala plugin), and about 8 GB of memory for Spark.

1. Download the data into `data/raw/` (it's not committed), as [data/README.md](data/README.md) describes.
2. `sbt test`
3. `make reproduce` runs every batch program below in order, in one sbt session; `make results` reruns just the graph features and Stage 1, rewriting `results/stage1.json`. Or, in the sbt shell, one per line. [batch/README.md](batch/README.md) says what each program reads, writes and reports:

```
batch/runMain aml.batch.IngestMain
batch/runMain aml.batch.FeaturesMain
batch/runMain aml.batch.GraphFeaturesMain
batch/runMain aml.batch.Stage1Main
batch/runMain aml.batch.RulesMain
batch/runMain aml.batch.ReasonsMain
batch/runMain aml.batch.Stage2Main
batch/runMain aml.batch.CasesMain
batch/runMain aml.batch.EllipticMain
batch/runMain aml.batch.EllipticModelMain
batch/runMain aml.batch.RobustnessMain
batch/runMain aml.batch.ModelExportMain
batch/runMain aml.batch.ReplayExportMain
monitor/runMain aml.monitor.LiveMonitor
monitor/runMain aml.monitor.LiveDashboard
```

## Project layout

| Module | What's in it | Main libraries | Tests |
|---|---|---|---|
| [`common`](common/README.md) | Rules DSL, reasons, cases, the plain-Scala model and feature engine, IBM CSV reader | Scala parser combinators | 46 |
| [`batch`](batch/README.md) | Ingest, features, models, checks | Spark 4.0.1 (SQL, MLlib), TableParser | 62 |
| [`monitor`](monitor/README.md) | Live monitor, actors, dashboard | Akka 2.8.8 typed actors and Streams, Akka HTTP | 41 |

Also: [`rules/`](rules) holds the hand-written rules and the reasons, read on every run; [`docs/`](docs/README.md) the decisions and the data dictionary.

Spark and Akka live in separate modules because their dependencies clash. [docs/decisions.md](docs/decisions.md) records 64 design decisions with their evidence; [docs/data.md](docs/data.md) describes every column of the cleaned data.

## How it's built

Every part is one GitHub issue, built on its own branch and merged through a pull request after CI passes; `main` is protected, so nothing reaches it any other way.

## Documentation

| Document | Contents |
|---|---|
| [Decisions](docs/decisions.md) | The 64 design decisions and findings, each with its evidence |
| [Results](results) | Measured results written by the runs themselves, with 95% intervals and the commit each came from |
| [GNN baseline](gnn/README.md) | The graph neural network measured against Stage 1, and how it avoids look-ahead |
| [Data dictionary](docs/data.md) | Every column of the cleaned data and every feature |
| [Data download](data/README.md) | Which files to download and where to put them |
| [Batch programs](batch/README.md) | The Spark programs in run order: what each reads, writes and reports |
| [Live monitor](monitor/README.md) | The actors, the API and the keyboard shortcuts |
| [Shared code](common/README.md) | The rules language, the plain-Scala model and the feature engine |
| [Rules](rules) | The hand-written rules and reasons, read on every run |
| [Contributing](CONTRIBUTING.md) | Branches, pull requests and the definition of done |
| [Attribution](ATTRIBUTION.md) | Libraries, data and other sources |

## Acknowledgements

Thank you to Professor Robin Hillyard ([@rchillyard](https://github.com/rchillyard)). This project was built while taking his course, CSYE 7200, and what it taught shows up throughout:

- **Scala throughout:** the batch pipeline, the live monitor and the shared code are all Scala 2.13, the version Spark needs, as in the course's spark-csv module.
- **Spark at scale:** 5,078,345 payments are checked, turned into 34 features each and scored with gradient-boosted trees in Spark SQL and MLlib.
- **Functional design:** the rules language is built with parser combinators, and the same rule runs as a Spark column in batch and as plain Scala live, with a test that they always agree.
- **Actors:** the live monitor is built on Akka typed actors and Streams.
- **His library:** [TableParser](https://github.com/rchillyard/TableParser) reads Elliptic's label and edge files into case classes ([decision 50](docs/decisions.md)).

## Credits

- **IBM AML data:** E. Altman et al., *Realistic Synthetic Financial Transactions for Anti-Money Laundering Models*, NeurIPS 2023 Datasets and Benchmarks.
- **Elliptic:** M. Weber et al., *Anti-Money Laundering in Bitcoin: Experimenting with Graph Convolutional Networks for Financial Forensics*, KDD 2019 Workshop on Anomaly Detection in Finance.
- See [ATTRIBUTION.md](ATTRIBUTION.md) for libraries and other help.

## License

[MIT](LICENSE)
