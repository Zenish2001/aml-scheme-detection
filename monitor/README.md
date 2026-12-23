# `monitor`: the live side

Checks payments one at a time, as a bank would, with no Spark: Akka Streams plays the payments in, the exported trees score each one, the reasons explain each alert, and typed actors group alerts into cases and run the hand-written rules beside the model. The dashboard is served by Akka HTTP.

Built on Akka 2.8.8 (typed actors and Streams) and Akka HTTP 10.5.3. Before running it, the batch programs must have written the trees, the settings and a replay file: `IngestMain` to `ReplayExportMain` in [batch/README.md](../batch/README.md).

## Run it

From the sbt shell:

```
monitor/runMain aml.monitor.LiveDashboard                             # HI-Small's test days, 20,000 payments a second
monitor/runMain aml.monitor.LiveDashboard data/replay/LI-Small 5000   # another replay, another pace
```

Then open http://127.0.0.1:8090. The replay starts when the page opens.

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
| `Assessor.scala` | Scores a payment with the plain-Scala trees and explains alerts with the kept reasons and the inputs that raised their score most |
| `CaseKeeper.scala` | An actor holding every alert; groups alerts sharing an account within 3 days into cases, named by shape |
| `RuleEngine.scala` | An actor applying `rules/aml.rules` to every payment, counting what each rule catches |
| `Sar.scala` | A SAR-style summary of a case: accounts, banks, payments, total, dates, reasons, and a paragraph |
| `SarDrafting.scala` | SAR narratives from a free local model (Ollama), every fact checked against the case, with the template as fallback |
| `SarEvalMain.scala` | Measures the narratives and the checker on every test-day case; writes `results/sar.json` |
| `Json.scala` | Just enough JSON reading for the local model's replies |
| `Replay.scala`, `UsdRates.scala` | Reading replay files and the exchange rates |
| `Dashboard.scala` | The JSON the page reads |

The page itself is one file, [`src/main/resources/dashboard/index.html`](src/main/resources/dashboard/index.html), with no build step and no outside libraries. It has four views, each with its own address (`#live`, `#alerts`, `#cases`, `#results`):

- **Live monitor:** the replay's controls, the stream's state (connecting, paused, finished, connection lost), running figures, the seismograph, the latest alerts as a table, the model against the rules, and the proposal's targets checked live.
- **Alerts:** the queue, sorted and filtered by score, day, amount, rail, scheme label and reason code. An alert opens with its evidence in separate parts: the transaction, the model's reason codes, the hand-written rules it matches, and the accounts' activity before it, each feature with its time window; the simulation's label is kept apart as an answer key.
- **Cases:** a network you can click to trace money into and out of an account, a timeline, a table of payments in time order showing where each one went next, the case's total, dates, rails and reason codes, a warning when there are too few payments to name a scheme, and the SAR-style summary as a draft for review.
- **Results:** the batch measurements from `docs/decisions.md`, each chart labelled with its dataset and time split, targets shown apart from measurements, IBM and Elliptic kept separate, and metrics that were never recorded marked so.

## The dashboard's API

| Endpoint | What it gives |
|---|---|
| `GET /events` | Server-sent events: `stats` four times a second, each `alert` as it happens (with its reasons, the facts behind them, and the hand-written rules it also matches), `reset` when the source changes |
| `GET /cases?limit=` | The largest cases so far (25 by default, up to 200), with their shape and size |
| `GET /case?key=` | One case in full, with its SAR-style summary |
| `POST /case/draft?key=` | The case's narrative written by the local model, checked; the template narrative if the model isn't there or its draft fails a check |
| `GET /rules` | Each hand-written rule's live counts, beside the model |
| `POST /control?pause=&rate=&threshold=` | Pause, change the speed, or move the alert threshold |
| `POST /upload` | Check a CSV in IBM's format instead of the replay (up to 250 MB, 1.5M payments) |
| `POST /replay` | Go back to the replay |
| `POST /stop` | Stop the server |

## Keyboard shortcuts

| Key | Does |
|---|---|
| `1` – `4` | Live monitor, Alerts, Cases, Results |
| `Space` | Pause or resume |
| `/` | Search for an account |
| `j` / `k` | Next or previous alert |
| `e` / `d` / `r` | Escalate, dismiss or mark reviewed |
| `Esc` | Close the open alert or case |

Triage decisions are kept in the browser (local storage), per data source, and can be exported as CSV. A case's alerts can be escalated together, and its SAR summary downloaded as a text draft with the analyst's notes.

## SAR narratives from a local model (free)

The case view's **Write with local model** button asks an open-source model running on this machine to write the case's narrative. It is free, needs no account or API key, and the case's data never leaves the machine. The model is given the case's facts only (accounts, payments, amounts, dates, payment methods, reasons), never IBM's labels or the model's scores, and is told to use nothing else.

Its draft is kept only if every fact in it checks out (`SarCheck`): each account, bank, dollar amount, date, time, count and payment method must be in the case, the total and the dates must be given, it mustn't claim laundering is proven, and it must be plain paragraphs. Otherwise the template narrative is used, which is right by construction, and the page says which checks failed. Without Ollama, everything works as before.

Setting it up, once:

```bash
brew install ollama          # or the installer from ollama.com
ollama serve                 # leave running (the desktop app does this for you)
ollama pull qwen2.5:7b       # about 4.7 GB; runs on a 16 GB Mac
```

Any other Ollama model works: `AML_SAR_MODEL=llama3.1:8b make dashboard`. `AML_OLLAMA_URL` points it at another machine. Drafts use temperature 0 and a fixed seed, so a case gets the same draft each time.

`make sar` (or `monitor/runMain aml.monitor.SarEvalMain`) measures it on every test-day case and writes [`results/sar.json`](../results/sar.json): how many of the model's drafts pass every check, which checks fail, seconds per draft, and how many deliberately planted errors (a wrong amount, an unknown account, a date or time outside the case, an inflated count, an unused payment method, a claim of proof) the checker catches. Without Ollama it still checks the templates and the planted errors.

## Tests

`sbt monitor/test` runs 41 tests: the assessor, both actors (with Akka's typed test kit), the SAR summary, the narrative checker and local-model writer (against a stand-in Ollama server), the replay reader and the dashboard's JSON.
