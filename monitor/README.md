# `monitor`: the live side

Checks payments one at a time, as a bank would, with no Spark: Akka Streams plays the payments in, the exported trees score each one, the reasons explain each alert, and typed actors group alerts into cases and run the hand-written rules beside the model. The dashboard is served by Akka HTTP.

Built on Akka 2.8.8 (typed actors and Streams) and Akka HTTP 10.5.3. Before running it, the batch programs must have written the trees, the settings and a replay file: `IngestMain` to `ReplayExportMain` in [batch/README.md](../batch/README.md).

## Run it

From the sbt shell:

```
monitor/runMain aml.monitor.LiveDashboard                             # HI-Small's test days, 20,000 payments a second
monitor/runMain aml.monitor.LiveDashboard data/replay/LI-Small 5000   # another replay, another pace
```

Then open http://127.0.0.1:8080. The replay starts when the page opens.

Without the dashboard, as fast as possible, to measure speed:

```
monitor/runMain aml.monitor.LiveMonitor                               # prints payments a second and decision times
monitor/runMain aml.monitor.LiveMonitor data/replay/HI-Small 5000     # at a fixed pace
```

`LiveMonitor` checks 150,535 payments a second, at 2.8 µs a decision (4.2 µs at the 99th percentile), and writes every alert to `data/live/alerts.jsonl`.

## How it fits together

```mermaid
flowchart LR
  R[Replay file or uploaded CSV] --> S[Akka Streams<br/>one payment at a time]
  S --> FE[FeatureEngine<br/>34 features, for uploads]
  FE --> A
  S --> A[Assessor<br/>score with the trees, explain]
  A -->|alerts| CK[CaseKeeper actor<br/>cases, SAR summaries]
  S -->|batches, with backpressure| RE[RuleEngine actor<br/>rules/aml.rules]
  A --> D[Dashboard<br/>Akka HTTP, server-sent events]
  CK --> D
  RE --> D
```

| File | What it does |
|---|---|
| `LiveDashboard.scala` | The web server and the paced stream; pause, speed and threshold controls; uploads |
| `LiveMonitor.scala` | The same stream at full speed, for timing, writing alerts as JSON lines |
| `Assessor.scala` | Scores a payment with the plain-Scala trees and explains alerts with the kept reasons |
| `CaseKeeper.scala` | An actor holding every alert; groups alerts sharing an account within 3 days into cases, named by shape |
| `RuleEngine.scala` | An actor applying `rules/aml.rules` to every payment, counting what each rule catches |
| `Sar.scala` | A SAR-style summary of a case: accounts, banks, payments, total, dates, reasons, and a paragraph |
| `Replay.scala`, `UsdRates.scala` | Reading replay files and the exchange rates |
| `Dashboard.scala` | The JSON the page reads |

The page itself is one file, [`src/main/resources/dashboard/index.html`](src/main/resources/dashboard/index.html), with no build step and no outside libraries.

## The dashboard's API

| Endpoint | What it gives |
|---|---|
| `GET /events` | Server-sent events: `stats` four times a second, each `alert` as it happens, `reset` when the source changes |
| `GET /cases` | Every case so far, with its shape and size |
| `GET /case?key=` | One case in full, with its SAR-style summary |
| `GET /rules` | Each hand-written rule's live counts, beside the model |
| `POST /control?pause=&rate=&threshold=` | Pause, change the speed, or move the alert threshold |
| `POST /upload` | Check a CSV in IBM's format instead of the replay (up to 250 MB, 1.5M payments) |
| `POST /replay` | Go back to the replay |
| `POST /stop` | Stop the server |

## Keyboard shortcuts

| Key | Does |
|---|---|
| `Space` | Pause or resume |
| `/` | Search for an account |
| `j` / `k` | Next or previous alert |
| `e` / `d` / `r` | Escalate, dismiss or mark reviewed |
| `Esc` | Back to the overview |

Triage decisions are kept in the browser (local storage), per data source, and can be exported as CSV. A case's alerts can be escalated together, and its SAR summary downloaded as a text draft with the analyst's notes.

## Tests

`sbt monitor/test` runs 21 tests: the assessor, both actors (with Akka's typed test kit), the SAR summary, the replay reader and the dashboard's JSON.
