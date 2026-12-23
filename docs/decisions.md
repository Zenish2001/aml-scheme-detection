# Design decisions

Each decision, why it was made, and the evidence behind it. Newest last.

## 1. Three modules: common, batch and monitor

**Decision:** Spark code (`batch`) and Akka code (`monitor`) live in separate sbt modules, with shared code in `common`.
**Why:** Spark and Akka each bring many libraries, and some of their versions clash. Separate modules keep each one's dependencies apart.

## 2. Read the IBM file with an explicit schema

**Decision:** `Ingest` gives Spark our own column names and types instead of reading them from the header. Bank and account IDs stay text.
**Why:** The header has two columns both called "Account". Many IDs start with zeros, and bank `021174` is not the number 21174.
**Evidence:** 5,078,345 rows read, 0 rejected.

## 3. Keep bad rows, and count them

**Decision:** A value that doesn't fit its type becomes null instead of stopping the job, and `Ingest.isValid` marks rows where everything parsed.
**Why:** Rejected rows can then be counted and reported, rather than silently dropped or crashing the run.

## 4. Save cleaned data as Parquet, one folder per day

**Decision:** The cleaned data is saved in Parquet format, partitioned by day (Elliptic: by time step).
**Why:** Spark reads Parquet much faster than CSV, and a single day can be read on its own for quick experiments.

## 5. Attach schemes by matching the patterns file to the transactions

**Decision:** Each transaction listed in `HI-Small_Patterns.txt` is matched to the same transaction in the main file on seven columns (time, both banks, both accounts, amount paid and its currency). Laundering transactions that no attempt lists get the scheme `UNASSIGNED`.
**Evidence:** All 3,209 listed transactions match; matched = listed for all 8 schemes; 1,968 laundering transactions are unassigned.

## 6. Guard against the Sep 11–18 tail

**Decision:** Models will not use date-based features, and results will be reported with and without Sep 11–18.
**Why:** Those days are 59% laundering (655 of 1,108 transactions), against 0.1% overall, because long schemes finish after the main 10 days. A model could score well just by learning that late transactions are laundering.

## 7. Read exchange rates from the data, not from the real world

**Decision:** Rates come from the data's own cross-currency transactions: amount received / amount paid.
**Why:** The simulator uses its own fixed rates. Every euro-to-dollar payment uses 1 EUR = 1.1718 USD, while the real rate in September 2022 was about 1.00, so real rates would make the paid and received amounts of one transaction disagree by about 17%. The simulator's rates match real ones from around August–September 2020.
**Evidence:** For almost every currency pair without Bitcoin, 90% of rates lie within 0.1% of each other.

## 8. Use total received / total paid, not the median rate

**Decision:** Each pair's rate is its total amount received divided by its total amount paid.
**Why:** Amounts are rounded to the cent, or to 6 decimals for Bitcoin, which badly distorts the rate of a tiny payment: the US Dollar to Bitcoin pair's rates spread 39.6%. Adding up the amounts first lets large payments dominate.
**Evidence:** Bitcoin = $11,882; going through Euro, UK Pound, Swiss Franc or Canadian Dollar instead gives $11,880–11,883.

## 9. One place to start Spark on a laptop

**Decision:** `LocalSpark.session` starts every Spark session, with both driver addresses set to 127.0.0.1.
**Why:** On a Mac, the hostname can resolve to 127.0.0.1 while Spark advertises the Wi-Fi address, and then Spark can't reach itself, so tests fail with "Connection refused".

## 10. Keep Elliptic's unknown labels

**Decision:** Elliptic transactions keep the label `unknown` (77% of them), with `isIllicit` left empty, rather than being dropped.
**Why:** They're still part of the payment graph, which graph features need, even though models can only learn from the labelled ones.

## 11. Account features from hourly totals, counting only whole hours before

**Decision:** Each account's activity is first added up per hour, and its 24-hour features add up the 24 hourly rows before the transaction's own hour.
**Why:** Comparing every payment with every other payment of the same account is far too slow for accounts with thousands of payments a day, while hourly rows cap the look-back at 24 rows. Payments earlier in the same hour aren't counted: times are only given to the minute, and counting a later payment would leak the future.
**Evidence:** For 1,053 sampled transactions, a brute-force count matches the feature exactly.

## 12. Read times as UTC

**Decision:** Spark reads the data's times as UTC.
**Why:** The times have no time zone. Read in a zone like India's (UTC + 5:30), every hour would be split differently, so hourly features would change from one computer to another.

## 13. Fixed values when there's no history

**Decision:** A feature with nothing to look at takes a fixed value instead of being empty: -1 for a ratio, a week (10,080 minutes) for a time gap, and 0 for a count.
**Why:** Models need a value in every column, and a fixed value that can't otherwise occur lets them treat "no history" as its own case.
**Note:** Early in the data, every account has little history, so results should also be checked on later days alone.

## 14. Compare with medians, not averages

**Decision:** Comparisons between laundering and normal transactions use medians and the share above zero.
**Why:** A few hub accounts make thousands of payments a day. A normal sender averaged 845 payments in the previous 24 hours, while the median is 3, so averages describe the hubs rather than a typical account.

## 15. Skip hubs as go-betweens

**Decision:** Accounts with more than 100 different counterparties are never the middle account of a path, and payments to or from them get no go-between count.
**Why:** They're banks and businesses, not the mule accounts that schemes pass through, and paths through them would multiply into billions.
**Evidence:** Only 15 accounts are hubs, but they touch 8.9% of transactions.

## 16. Paths must happen in order, and are stored with lists of hours

**Decision:** A path counts only if each step came in a later hour than the one before, all within the 7 days before the transaction. Each two-step path is stored once, with the hours of each step as lists.
**Why:** Payments that happen out of order don't form a loop. And one row per pair of hours would make the table far too large; with lists, all the graph features take about a minute.
**Evidence:** Brute-force counts from individual payments agree for 1,056 sampled transactions.

## 17. Cross-rail behavior doesn't exist in HI-Small

**Finding:** No account receives money through one rail and pays through the other within a day: Bitcoin activity happens in separate accounts, and none of the listed schemes use Bitcoin. The feature `senderRecvOtherRail24h` stays for Part 6, but carries no signal in this dataset.

## 18. Split by time: train on Sep 1-5, choose on Sep 6, report on Sep 7-10

**Decision:** Models learn from Sep 1-5, choices between them are made on Sep 6 alone, and results come from Sep 7-10. The tail after Sep 10 is reported apart.
**Why:** In real life a model only ever scores the future. A random split would let it learn from later days, and choosing on the test days would make the test results too optimistic.

## 19. Train on every laundering transaction and 5% of the normal ones

**Decision:** The training set keeps all 1,999 laundering transactions from Sep 1-5 and a 5% sample of the normal ones: 139,748 rows.
**Why:** With 0.1% laundering, a model trained on everything mostly learns to say "normal". The sample keeps the ranking it learns and trains 20 times faster.

## 20. Drop hourOfDay

**Decision:** The model doesn't use `hourOfDay`.
**Evidence:** With it, test PR-AUC was 0.082; without it, 0.118. Normal transactions cluster at midnight UTC in this simulator, and the model was learning that habit rather than laundering.

## 21. Compare rules and models at the same number of alerts

**Decision:** Each rule is compared with the model's top N transactions, where N is how many alerts the rule raised.
**Why:** A rule that raises more alerts will always catch more; comparing at equal volume shows which is better at choosing.
**Evidence:** At every rule's volume, the model caught 1.4 to 2 times as much laundering.

## 22. Train on 20% of normal transactions, with bigger trees

**Decision:** The training set keeps 20% of normal transactions (554,820 rows), and the model uses 120 trees of depth 7. This replaces the 5% in decision 19.
**Why:** With 5%, the model saw too few of the 15 hub accounts and ranked their large, regular payments highest: 91 of the top 100 test alerts were false alarms, from just 14 senders, mostly hubs. Bigger trees alone made things worse, because they memorized the small sample.
**Evidence:** On the validation day, PR-AUC rose from 0.164 to 0.351, and top-25 precision from 8% to 96%. On the test days, PR-AUC rose from 0.118 to 0.269, and top-25-a-day precision from 9.0% to 93.0%.

## 23. Report alerts per account as well as per transaction

**Decision:** Results show alerts per sending account (each covering that sender's whole day) beside alerts per transaction.
**Why:** Analysts investigate accounts, and a busy account should take one alert, not hundreds.
**Evidence:** At 250 alerts a day on the test days, account alerts cover 48.0% of laundering payments at 52.8% precision; transaction alerts cover 23.9%.

## 24. hourOfDay stays out, though the evidence is now mixed

**Decision:** The model still doesn't use `hourOfDay`.
**Why:** Models are chosen on the validation day alone, and there the model without it scores higher (0.351, against 0.332). On the test days the model with it scores higher (0.290, against 0.269), but choosing on the test days would make them meaningless. The hour pattern also looks like a habit of the simulator. To revisit in Part 6.

## 25. Rules are text, read into one tree with two evaluators

**Decision:** Rules live in `rules/aml.rules`, as text. A parser written with parser combinators, in `common`, reads them into a tree of comparisons joined by and, or and not. `RuleColumns` evaluates the tree as a Spark column for batch data, and `Rules.matches` evaluates it in plain Scala for the live monitor.
**Why:** Rules can be read and changed without touching code, and one tree means batch and live monitoring always give the same answers.
**Evidence:** `RuleColumnsSpec` checks that both evaluators match exactly the same rows. The three rules from Part 4a, now read from the file, give exactly the same results as their Scala versions: 52.0%, 46.7% and 12.7% recall.

## 26. Rules explain alerts; the model ranks them

**Finding:** Given the same number of alerts, the model catches more laundering than every rule: 24.4% against 4.4% for the most precise rule, and 88.4% against 75.4% for all five rules together. The most precise rule (money passed on within an hour, by ACH, to a new payee) is right 7.35% of the time; the model's top 250 alerts a day, 47.7%.
**Decision:** In Part 4c, the rules become reason codes that explain the model's alerts, rather than a second detector.

## 27. Reasons are rules whose text explains an alert

**Decision:** Reasons live in `rules/reasons.rules`, in the rules language. A reason's name is the text an analyst reads, and `{feature}` in it is filled in with the transaction's value, such as "Money passed on {senderMinutesSinceReceived} minutes after it arrived". Alerts are explained in plain Scala (`Rules.matches`), as the live monitor will explain them.
**Why:** An analyst can't act on a score alone. Reusing the rules language means no new parser, and reasons can be changed without touching code.

## 28. A reason must make laundering at least 1.5 times as likely

**Decision:** Each reason's lift is measured on the training days: how many times more common laundering is among the transactions it matches than among all of them. Only reasons with a lift of at least 1.5 are shown, strongest first, each with its lift.
**Why:** A reason that doesn't make laundering more likely misleads an analyst. Measuring on the training days leaves the test days unseen.
**Evidence:** 7 of 13 reasons are kept, from loops (543.8x) to new payees (1.7x). Six are set aside, including money passed on within an hour (0.9x) and 3 times the sender's average payment (1.0x). On the test days' top 100 alerts a day, every caught laundering alert still has at least two reasons, and the 13 alerts with no reason are all false alarms. "Paid by ACH" (7.4x) reflects this simulator, where the listed schemes nearly always use ACH.

## 29. Naming the scheme from one payment is a weak baseline

**Finding:** The Stage 2 model (a balanced random forest, chosen on the validation day) names the right scheme for 34.5% of the listed laundering on the test days, against 19.6% for always guessing the commonest scheme. Macro F1 is 0.315. SCATTER-GATHER is named best (F1 0.571), and RANDOM worst (0.161).
**Why:** A scheme belongs to a group of payments, and single payments from different schemes look alike: 61 of 117 FAN-IN payments were taken for GATHER-SCATTER, whose first half is a fan-in; 46 of 129 FAN-OUT payments for SCATTER-GATHER, whose first half is a fan-out; and 78 of 234 STACK payments for BIPARTITE.
**Next:** Name the scheme from the shape of whole cases (decision 30).

## 30. Name the scheme from a case's shape, not from one payment

**Decision:** `Cases.shapeOf` names the scheme of a group of payments from who paid whom (a loop, one account paying many, go-betweens, layers and so on), with readable rules that learn nothing from the data, and gives its reason.
**Evidence:** With IBM's attempts as cases, the shape names the scheme for 94.4% of test-day payments, against 34.5% for the Stage 2 model (macro F1 0.938 against 0.315). Of the 79 attempts named wrongly, 65 have 3 payments or fewer, too few to show a shape.

## 31. Group cases by accounts shared within 3 days

**Decision:** Payments that share an account within 3 days, directly or through a chain, form a case. The window was chosen on Sep 1-6 from 1, 3, 7 and 14 days and no limit.
**Evidence:** With 3 days, 83.5% of IBM's attempts stay whole and 93.1% of cases are exactly one attempt; 53.5% of test-day payments are named right by their case's shape. Longer windows merge unrelated attempts.
**Limit:** Even with no time limit, 14% of attempts stay split, so their pieces share no account. Most BIPARTITE and STACK attempts come apart (219 and 205 cases from 49 and 43 attempts): their payments are linked only by IBM's bookkeeping, and no grouping by accounts can rebuild them.

## 32. The unlisted laundering is mostly isolated payments

**Finding:** 1,282 of the 1,306 cases made only of unlisted (UNASSIGNED) laundering are single payments, connected to no other laundering. So most of it has no network shape to find.
**Next:** The live monitor will name a case by its shape when it has enough payments, and fall back on the Stage 2 model for single payments.

## 33. The Stage 1 results hold on every test day

**Finding:** Precision at the top 100 alerts a day is 82-87% on each of Sep 7-10, and PR-AUC 0.23-0.37. Including the tail would lift PR-AUC from 0.269 to 0.391, which is why it's always reported apart.

## 34. The midnight pattern is routine internal transfers; hourOfDay stays out for good

**Finding:** In the hour after midnight UTC, 39.3% of normal payments are self-transfers (7.7% at other hours), 40.5% are within one bank (9.8%), and 37.2% are reinvestments (5.5%). Only 0.4% are at exactly 00:00, so they aren't scheduled to the minute.
**Decision:** `hourOfDay` stays out. Its signal is already in `isSelfTransfer`, `isSameBank` and the payment format, and it's a habit of the simulator. This closes decision 24.

## 35. Bitcoin laundering is a blind spot

**Finding:** On the test days, 22 laundering payments went through Bitcoin and the top 100 alerts a day caught none of them, against 17.2% of the 1,970 bank ones. Bitcoin laundering is rare in this data (all of it unlisted), so the model learned bank patterns.
**Next:** A real system would need a model for each rail; Elliptic (decision 36) shows a Bitcoin model can work.

## 36. On Elliptic's real data, the methods hold

**Decision:** With the paper's split (learn from time steps 1-34, test on 35-49), models were chosen on steps 30-34 after learning from 1-29, so the test steps stayed unseen. The time step is never a feature.
**Evidence:** A random forest on all features reaches an illicit F1 of 0.825 (precision 96.2%, recall 72.2%), against 0.788 in Weber et al. (2019); on local features only, 0.792 against 0.694. Logistic regression is far below the paper's (0.112 against 0.457), as it wasn't tuned.
**Finding:** After the dark market shut down at step 43, F1 falls from 0.912 to 0.032, as the paper found: a model trained on the past fails when criminals change behaviour.

## 37. The model works on data it has never seen, which is harder

**Test:** The whole pipeline ran on LI-Small, a separate IBM simulator run with rarer laundering (1 in 1,942 payments, against 1 in 981 in HI-Small), and the HI-Small Stage 1 model scored its Sep 6-10 days without retraining.
**Finding:** The HI-Small model reaches a PR-AUC of 0.036 (random guessing: 0.0006), and 44.0% of its top 25 alerts a day are laundering. A model trained on LI-Small's own first 5 days, with the same settings, does no better (PR-AUC 0.026, 47.2% of its top 25; rerun after the hub fix of decision 59, which moved it from 0.029 and 39.2%), so not retraining costs little here: HI-Small has twice as much laundering to learn from.
**Why it's lower than on HI-Small (0.269):** LI-Small is harder even for its own model. Its laundering is half as common, and more of it may be disguised as ordinary payments, with no network shape to find. The rules lose recall too (52.0% to 42.6% for the first), and the model still beats each at the same number of alerts.
**Data checks:** 6,924,049 rows read and 0 rejected; one published table lists 6,924,055. All 15 currencies have rates, identical to HI-Small's.

## 38. Serve the model without Spark

**Decision:** The Stage 1 model's trees are exported to a text file, `data/models/stage1-trees.txt`, and `ScoringModel` (in `common`) scores payments from it in plain Scala, using Spark's own formula for the probability.
**Why:** The live monitor scores one payment at a time, as it arrives. Starting Spark takes seconds and gigabytes, far too heavy for that.
**Evidence:** 120 trees and 27,382 nodes (594 KB). On 18,344 test-day payments, the largest difference from Spark's score is 4.44e-16, from adding up the trees in a different order, and none differ by more than 1e-9. Scoring takes 3.0 microseconds per payment (median; 4.1 at the 99th percentile), about 338,000 payments a second on one core.

## 39. The live monitor: Akka Streams and one actor

**Decision:** `LiveMonitor` streams payments one at a time with Akka Streams, scores each with the exported trees, explains those above the threshold with the kept reasons, and sends them to the `CaseKeeper` actor, which groups alerts into cases by shape. The threshold is the score of the 100th highest payment on the validation day, so the test days stay unseen.
**Evidence:** On the 4 test days, 1,828,316 payments in 12.1 s, 150,535 a second, reading the file included; 2.8 microseconds per decision (median; 4.2 at the 99th percentile). 335 alerts (83 a day), 88.7% of them real laundering, grouped into 89 cases, the largest a cycle of 21 alerts, all laundering. These agree with the batch results (84.5% precision at 100 alerts a day).

## 40. Features are computed in batch; decisions are made live

**Decision:** The 34 features come from the batch pipeline, exported with each payment in the replay file. The monitor scores, explains and groups payments live, one at a time, with no Spark.
**Why:** The features need a week of history per account, and the graph features need paths between accounts. Computing them as payments arrive would need a streaming feature store, which is a project in itself. Any IBM-format file can be prepared with `TransferMain` and `ReplayExportMain`, then streamed.

## 41. A dashboard that explains itself

**Decision:** `LiveDashboard` serves a web page with Akka HTTP. Alerts reach it as they happen (server-sent events), with running totals four times a second, and it asks the `CaseKeeper` actor for cases. The page is written for someone new to AML: a plain explanation, a guide to reading it, drawings of the 8 shapes, explanations on hover, alerts that open to show why they were flagged and the facts behind them, and cases that open to show their money drawn as a network.
**Controls:** pause, speed, and the alert threshold, which can move while the replay runs. A "with this threshold" line shows its alerts a day and how many are real, so the trade-off every bank faces is visible at once.
**Also:** the page is sent with `Cache-Control: no-store`, so a browser never shows an old copy of it after an update.

## 42. The model saves analyst hours against every rule

**Measure:** for each rule, the hours its alerts would take at 20 minutes each, against the hours for the model's highest-scored alerts needed to find the same laundering, on the test days.
**Evidence:** the model saves 88.5%, 67.8%, 93.1%, 92.2% and 96.3% of the hours against the five rules, and 63.7% against all five together. The proposal's target was 30%. For example, the model finds the 252 laundering payments the loop-or-go-between rule finds in its top 281 alerts (94 hours), against the rule's 4,071 (1,357 hours).
**Also:** this turns the "2× as many cases at the same alert volume" criterion, met for 3 of 5 rules, into something every rule meets: the same laundering with 64-96% fewer alerts.

## 43. Our own graph features add nothing on Elliptic

**Features:** each transaction's in- and out-degree, and its different neighbours two steps back and forward (Bitcoin transactions can't form loops, so these replace the cycle features).
**Finding:** illicit transactions have fewer neighbours (0.73 two steps back, against 1.59 for licit ones), but adding the four features changes PR-AUC by +0.4% on the local features and +0.1% on all of Elliptic's own (0.790 to 0.791), and they rank 100th to 150th of 169 inputs. The proposal's 10% target isn't met: Elliptic's aggregated features are already built from each transaction's neighbours, so counting them again adds nothing new.
**Note:** results move in the third decimal place between runs (0.779 here against 0.782 in Part 6), because the random forest samples rows by position, and the join changes their order.

## 44. Every case gets a SAR-style summary

**Decision:** `Sar` gathers what an analyst needs for a Suspicious Activity Report (accounts and banks, payments and their total in US dollars, dates, payment formats, and reasons with how many alerts each explains) and writes it as one paragraph. The paragraph never uses the replay's labels, which a real analyst wouldn't have. The dashboard shows it at the top of each case, with a button to copy it.
**Evidence:** summaries for all 89 cases of the test days take 54.9 microseconds each at the 95th percentile, against the proposal's target of under 2 seconds.

## 45. A rule-engine actor checks every payment, with backpressure

**Decision:** `RuleEngine`, an Akka actor, applies `rules/aml.rules` to every payment beside the model, and counts what each rule flags and how much of it was real. The stream sends payments in batches and waits for each to be checked, so the actor can never fall behind and fill memory.
**Evidence:** over the 4 test days, the actor's counts match the Spark rules exactly (for example 110,768 alerts at 0.9% real for "new payee, receiver sent nothing in 24 hours"), while the model raises 335 alerts at 88.7% real. With the actor, the monitor still replays 137,924 payments a second.

## 46. A dashboard designed for someone new to AML

**Decision:** the page leads with the replay's clock and the payment strip, then the key figures; alerts form one filterable list; the model and the rules are compared as bars; cases show a small drawing of their shape; and the guide opens in its own window on a first visit. Plain colours: blue only for the model and controls, red only for laundering. Headings and case summaries use Charter, a serif built into macOS, so the summaries read like reports.
**Note:** halfway through a replay, the rules look better than they end up, because their false alarms cluster on Sep 9 and 10.

## 47. The features are computed live too, identical to Spark

**Decision:** `FeatureEngine` (in `common`) computes all 34 features in plain Scala, one hour of payments at a time, in time order: each payment sees only earlier hours (or earlier minutes, for the minutes since money arrived), and history older than a week is forgotten as time moves on. Hubs come from a first pass over the payments, as in batch.
**Evidence:** fed every payment from Sep 1 to Sep 7 (3,731,672), its features for all 482,751 payments of Sep 7 match Spark's in every one of 16,896,285 values, at about 100,000 payments a second.
**Why it matters:** this lifts the limit of decision 40. The monitor no longer needs features computed in batch, so it can score payments it has never seen, such as an uploaded file.

## 48. Check your own file, with every feature computed live

**Decision:** the dashboard accepts any file of payments in IBM's format. `IbmCsv` checks every line (columns, times, amounts, currencies; the laundering flag is optional) and reports bad lines by number. The file is saved to disk as it arrives and read once, away from the web server's threads, then streamed through the `FeatureEngine`, the model and the rule-engine actor, with no Spark. The engine hands back each payment's features as soon as they're computed, which still matches Spark exactly (0 differences in 16,896,285 values, at 106,917 payments a second).
**Evidence:** on Sep 3-4 of LI-Small, a dataset the model never saw, 565,802 payments gave 15 alerts, 14 of them real laundering (93.3%), at 7.8 microseconds a decision, while the rules raised up to 271,872 alerts at 0.2-3.0% real. It caught only 2.4% of the laundering: the threshold was set on HI-Small, and LI-Small's laundering is harder to find (decision 37).
**Note:** the check compares 35 values a payment: the model's 34 features, plus `hourOfDay`, which is computed but not used (decision 34).

## 49. The live monitor's limit: one hour of up to 150,000 payments

**Finding:** the first hour of IBM's files is a burst from the simulator starting up (most of LI-Small's first million lines). Every account's recent history has to be held in memory, so that one hour is more than the live monitor can hold, and it froze.
**Decision:** files whose busiest hour holds more than 150,000 payments are refused at once, with the reason and a suggestion. Ordinary hours hold far fewer (about 60,000 in HI-Small's busiest test-day hours, 35,000 in LI-Small's Sep 3), so real traffic is unaffected. The monitor runs in its own JVM with 6 GB, and whichever was asked for last, an upload or the test days, wins.

## 50. TableParser reads Elliptic's narrow files; Spark reads the wide ones

**Decision:** `EllipticTables` parses `elliptic_txs_classes.csv` and `elliptic_txs_edgelist.csv` into typed case classes (`EllipticClass`, `EllipticEdge`) with Prof. Hillyard's TableParser, as the course's spark-csv module does: a column helper (the header's `class` is a Scala keyword, so the field is `label`), `cellParser2`, and a forgiving `HeadedCSVTableParser` that skips bad rows. `EllipticMain` reads both files both ways and prints the counts side by side.
**Why not everywhere:** IBM's 5 million rows go straight into Spark, where an explicit schema is faster and keeps bad rows countable (decisions 2 and 3); TableParser builds the whole table in memory first. Elliptic's features file has 167 columns, more than a case class can sensibly hold. The two narrow files are where a typed parser fits.
**Evidence:** `EllipticTablesSpec` checks the typed rows, the `class` alias and that a bad row is skipped rather than failing the file.

## 51. Graph features from Spark joins, not GraphFrames

**Decision:** The proposal named GraphFrames motif queries. The graph features (decision 16) are instead two-step paths built with Spark joins over hourly edges, with the 15 hub accounts left out as go-betweens; GraphX and GraphFrames are not used, and GraphX was removed from the build.
**Why:** A motif such as `(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)` matches every triangle in the graph before any time filter applies, which on 5 million payments with hubs is far too large. The joins keep only paths whose steps happen in order within 7 days, store each path once with lists of hours, and run in about a minute.
**Evidence:** a brute-force check recomputes `reciprocal7d`, `cyclePaths7d` and `scatterGatherPaths7d` payment by payment for about 1,050 sampled payments, with 0 mismatches. Cases are grouped by shared accounts in plain Scala (`Cases`, `CaseKeeper`), which the live monitor can also run, instead of GraphFrames' connected components.

## 52. Cross-rail laundering isn't in the data

**Finding:** The proposal planned features for money that switches between bank rails and Bitcoin. IBM's simulator never does this: no account receives through one rail and pays through the other within a day (decision 17's finding), and none of the 370 listed attempts uses Bitcoin. Elliptic has only Bitcoin.
**Decision:** the cross-rail feature stays, but the claim is replaced by what the data shows: Bitcoin laundering is a separate blind spot (decision 35), and Elliptic shows a Bitcoin-only model works (decision 36). "Recall with and without a Bitcoin hop" from the proposal becomes "recall on Bitcoin against bank payments": 0 of 22 against 17.2%.

## 53. The dashboard as an analyst's console, with triage

**Decision:** the dashboard (`monitor/src/main/resources/dashboard/index.html`) is laid out as an analyst's workspace: an alert queue on the left, an investigation pane in the middle, and the model against the rules, cases and the schemes caught on the right. Opening an alert shows its score against the threshold, the sender and receiver, its reasons with their lift, the facts the model saw and its case. Accounts are clickable everywhere and searchable (press `/`), with every alert that touched them drawn as a network. Each alert can be escalated, dismissed or marked reviewed, with a note, from buttons or the keyboard (`e`, `d`, `r`; `j` and `k` move through the queue), and the decisions can be exported as CSV. It has light and dark themes and works on a phone.
**Why:** this is the "analyst triage" from the proposal's "if I finish on time" list. Triage is kept in the browser (`localStorage`, per replay or file) so the monitor's server, and its tested JSON, stay unchanged.
**Account lookups:** they run over the alerts held in the page (the latest 400), in well under the proposal's 2-second target.

## 54. Where 2× against a rule is possible at all

**Measure:** `RulesMain` now prints the model's recall as a multiple of each rule's, at the rule's alert count, and whether 2× is possible at all: recall can't pass 100%, so a rule that already catches over half the laundering leaves no room for it.
**Evidence (test days):** the model catches 3.08×, 5.10× and 12.14× as much as the loop-or-go-between, passed-on-within-an-hour and just-under-$10,000 rules. Against "new payee, receiver sent nothing in 24 hours" it catches 1.68×; that rule already catches 52.0%, so the most any model could reach is 1.92×. Against "new payee, over $5,000" it catches 1.48× (69.0% against 46.7%), where 2× would need 93.4%: a real miss. Against all five together, 1.17×, at most 1.33×.
**So:** the criterion stays partly met, for 3 of 5 rules, with one of the two misses impossible by arithmetic. The analyst-hours measure (decision 42) is the one every rule meets: 77.7% to 96.6% fewer hours each, 64.3% for all five.

## 55. Neighbour averages: our graph features match Elliptic's own

**Features:** besides the four neighbour counts (decision 43), the average of each of the 93 local features over the transactions linked to each one, either way, computed from the edge list and using only neighbours' features, never their labels. Elliptic's own aggregated features give neighbours' maximum, minimum, deviation and correlation, but not their average.
**Evidence (random forest, steps 1-34 to 35-49):** PR-AUC 0.780 on the local features; 0.792 adding our graph features; 0.791 with Elliptic's own aggregated features instead; 0.791 with both. F1: 0.790, 0.820, 0.827 and 0.832. The neighbour counts alone change PR-AUC by -0.3%.
**Finding:** from the edge list alone, our features recover 111% of what Elliptic's aggregated features add, so the graph signal is captured. But all neighbour information together adds only about 1.4% PR-AUC on this data, so the proposal's 10% target was out of reach here: +1.5% over the local features, +0.0% over all 165. The best F1, 0.832, comes from Elliptic's features plus ours.

## 56. Two targets revised, openly

**What:** two of the proposal's targets turned out impossible on this data, for reasons the measurements show, not because of the model. Each is revised to what can be tested, and the README names the original next to the new one.
**Real-data check:** originally "our graph features add ≥ 10% PR-AUC on Elliptic". Decision 55 shows that all neighbour information together, Elliptic's own aggregated features included, adds only 1.4% over the local features, so no neighbour feature could add 10%. Revised to "our graph features capture what Elliptic's own neighbour features add". Met: ours, from the edge list alone, recover 111% of it (PR-AUC 0.792 against 0.791).
**Model against rules:** originally "2× the laundering at the same alert volume". Against a rule that already catches over half the laundering, 2× needs recall over 100% (decision 54), so it can't be met by any model. Revised to "2× wherever 2× is possible", which leaves out "new payee, receiver sent nothing in 24 hours" (≤ 1.92×) and the five rules together (≤ 1.33×). Still partly met: 3 of the 4 remaining rules; against "new payee, over $5,000", 1.48×. `RuleRecallMain` tries four versions of the model aimed at recall at that rule's alert count, to see whether that miss can be closed.

## 57. One more try at "new payee, over $5,000": no change

**Tried:** `RuleRecallMain` trained four versions of the model aimed at recall at the rule's alert count, chose on the validation day (Sep 6, 1,339 alerts) and measured the chosen one once on the test days (27,847 alerts). On the validation day, recall at that volume: Stage 1 as chosen 48.2%; trained on every normal transaction 51.0% (PR-AUC 0.338, the best); laundering weighted 5× 47.8%; depth 8 with 250 slower trees 48.8%. The rule: 46.7%.
**Evidence (test days):** the chosen version, every normal transaction, reaches 69.0% against the rule's 46.7%: 1.48×, the same as Stage 1. 2× needs 93.4%.
**Why:** of the 617 laundering payments still missed at that volume, 72.6% are $5,000 or less, 45.2% go to a payee paid in the 7 days before, and 488 (79%) belong to no listed scheme (UNASSIGNED). They look like ordinary payments on every feature we have; more training data, weighting or bigger trees don't separate them.
**So:** the Model against rules row stays partly met, 3 of the 4 rules where 2× is possible. Stage 1 is kept as it is: the version trained on every normal transaction is 5 times bigger to train and no better on the test days.

## 58. The dashboard as four views, with evidence kept apart

**Decision:** the dashboard is split into four views: Live monitor, Alerts, Cases and Results. An alert opens with its evidence in separate parts: the transaction, the model's reason codes, the hand-written rules it matches (now sent with each alert), and the accounts' activity before it, each feature labelled with its time window. The simulation's label is kept apart, as an answer key the model never sees. A case is traced through a network that can be clicked, a timeline and a table showing where each payment's money went next; with 3 payments or fewer it says the shape can't identify a scheme (decision 30). The Results view shows only numbers recorded here, each chart labelled with its dataset and split, IBM and Elliptic apart, and leaves unrecorded metrics (the full precision-recall curve, most per-scheme F1 values, the full confusion matrix) marked as not recorded.
**Why:** an analyst prioritizes alerts and has to explain each decision. Separating the model's reasons from independent rules, and both from the label, shows what each source says without implying that a high score proves laundering.


## 59. Hubs found from the training days only

**Decision:** `GraphFeatures.trainingHubs` finds hub accounts (decision 15) from Sep 1–5 only, and every program that builds features for the model uses it: `GraphFeaturesMain`, `FeatureEngineCheckMain`, `Stage1Diagnose` and `TransferMain`.
**Why:** hubs were found over all 18 days, so the validation and test days helped decide which accounts the graph features skip. That is a look-ahead, however mild: nothing about a day the model is scored on should shape its inputs.
**Evidence:** the training days alone give the same 15 hubs as all 18 days, so every feature value is unchanged, and the brute-force checks still find 0 mismatches on 1,056 sampled transactions. A test checks that an account which becomes a hub only on a test day isn't treated as one. LI-Small's saved graph features predate this; deleting `data/clean/li-small/features_graph` rebuilds them with the change.
**Finding:** rewriting `features_graph` with identical values moved the test PR-AUC from 0.253 to 0.269, and precision at 100 alerts a day from 76.3% to 84.5%, on this one machine. Spark's `sampleBy` depends on how the Parquet files are split into partitions, so the training sample changes (554,834 rows against 554,820). The two figures the README gave as "a run" and "a laptop rerun" are the same model on the same features, written out twice. Decision 60 measures how much of a difference that is.

## 60. Every headline number saved by the run, with a 95% interval

**Decision:** `Stage1Main` writes everything it reports to `results/stage1.json`, a committed file: the commit it ran from, the split, PR-AUC for each model, precision and recall at each daily alert budget, the model against the rules, and every feature importance. Each figure carries a 95% interval: a bootstrap over the test-day transactions for PR-AUC (`Confidence.bootstrapPrAuc`, 200 resamples with Poisson weights), and a Wilson interval for each precision. `make results` rebuilds the graph features and reruns Stage 1; `make reproduce` runs the whole batch pipeline in order.
**Why:** the README's numbers were copied from console output, so nobody could check a figure against the run that produced it. A rerun now shows what moved with `git diff results/`.
**PR-AUC, exactly:** Spark's evaluator groups scores into 1,000 bins once there are more distinct scores than that. On the 1,828,316 test-day scores it gives 0.269; computed exactly, PR-AUC is 0.274. A test checks the two agree when there are fewer distinct scores than bins. Both are saved, labelled.
**Evidence (test days):** exact PR-AUC 0.274, 95% interval 0.253 to 0.296. Precision at 100 alerts a day 84.5% (338 of 400), 95% interval 80.6% to 87.7%. The earlier 0.253 run falls inside the PR-AUC interval: the drift between partitionings is about as large as the sampling uncertainty of the test days themselves, so differences smaller than about 0.02 PR-AUC shouldn't be read as real.

## 61. A graph neural network as a second model, measured on the same days

**Decision:** `gnn/` is a separate Python module (PyTorch, no Spark) with a directed GraphSAGE that scores each payment from the two accounts' neighbourhoods. It is trained and measured against Stage 1 on exactly the same payments, split and metrics, and `make gnn` writes `results/gnn.json`. Stage 1 stays the production model; the monitor does not use the GNN.
**Why:** Stage 1 sees the graph only through hand-made features (fan-in, pass-through, cycles, scatter-gather paths). A model that learns from the payment graph directly is the obvious question a reviewer asks, and it should be answered with a measurement, not a claim.
**No look-ahead:** payments are scored in 6-hour blocks. Each block's graph is the payments of the 168 hours before it, never the block itself, so no payment, and no label, is seen before it happens; a test checks this. Inputs are standardised on the training days only, and the epoch kept is the one with the best validation-day PR-AUC.
**Four models, test days (1,828,316 payments, PR-AUC exact with a 200-resample bootstrap interval):**

| Model | PR-AUC (95% interval) | Precision at 100 alerts a day | Laundering F1 |
|---|---|---|---|
| Stage 1 GBT (its saved scores) | 0.274 (0.253–0.293) | 84.5% (80.6–87.7%) | 0.302 |
| MLP on Stage 1's inputs, no graph | 0.287 (0.267–0.308) | 75.8% (71.3–79.7%) | 0.343 |
| GNN on raw payment fields only | 0.169 (0.154–0.186) | 46.0% (41.2–50.9%) | 0.244 |
| GNN on Stage 1's inputs | **0.319** (0.298–0.341) | 80.2% (76.1–83.9%) | 0.318 |

**Finding:** the GNN with Stage 1's inputs ranks best overall: PR-AUC 0.319 against 0.274, and the two intervals do not overlap, if only just (0.293 and 0.298). It also has the best precision at 25 alerts a day (95%) and 250 (56.6%). At 100 alerts a day Stage 1 is still ahead (84.5% against 80.2%, intervals overlapping), so for the budget the project is built around, the trees remain the better choice, and they run in 2.8 µs in plain Scala. The graph alone, with raw payment fields, is far weaker (0.169): the hand-made features carry most of the signal, and the graph adds to them rather than replacing them.
**Limits:** one seed, one run. All three neural models hit the 40-epoch limit while the validation score was still rising, so they are undertrained, not tuned; the GNN took about 50 minutes on an M-series GPU. The intervals are from separate bootstraps, not a paired test on the same resamples, which would be the stricter check.
**Revisited in decision 63:** on 5 more seeds with a paired comparison, the GNN averages 0.296 and the same network without the graph 0.311, so the graph's gain here was a favourable seed.

## 62. SAR narratives from a free local model, kept only when every fact checks out

**Decision:** the case view can ask an open-source model running on the analyst's own machine (Ollama, `qwen2.5:7b` by default) to write a case's SAR narrative. `SarCheck` compares the draft with the case: every account, bank, dollar amount, date, time, count and payment method it states must be in the case, it must give the total and the dates, it mustn't claim laundering is proven, and it must be plain paragraphs. A draft that fails any check is set aside and the template narrative (Part 8b) is used instead, with the failed checks shown. `make sar` writes `results/sar.json`.
**Why:** the template is always right but reads like a form; a language model reads like an analyst but can state things that aren't so, which in a filing is the worst kind of mistake. Checking every fact lets the model write the prose while the case's data decides what is true. A local model, rather than a paid API, keeps it free, needs no account, and keeps case data on the machine, as a bank would require. The model is given no labels and no scores, so it can't leak the answer key.
**Why not train our own:** real SARs are confidential, so there is nothing public to train a writer on; a model trained on a few thousand simulated cases would write fluently and get facts wrong.
**Evidence (HI-Small test days, 89 cases from 335 alerts):** the template narrative passes every check in 89 of 89 cases, so the checker raises no false alarms on correct text. One error of each of 9 kinds planted into every case's narrative (a wrong amount, an unknown account or bank, a date outside the case written as 2022-09-30 or as "September 30, 2022", a time, an inflated count, an unused payment method, a claim of proof): 801 of 801 caught. Tests cover each check, rounding ("$4.0 thousand" passes, "$4.2 thousand" doesn't), counts that a reason legitimately quotes, the fallback, and the Ollama call against a stand-in server.
**What the first runs changed:** on the 5 largest cases, 4 drafts first failed only because they left out the total or wrote dates as "September 7 to 10", which the checker didn't read; the prompt now asks for the dates and total first, and dates in words are checked too, so a wrong one can't slip past. Two checks were too strict and rejected correct drafts: "no laundering is proven" (a negated claim, now allowed within its clause) and an all-digit account ID read as a count ("070|100428780 to account"). Each fix has a test that fails without it.
**The local model, all 89 cases (`qwen2.5:7b`, temperature 0):** 89 of 89 drafts pass every check, so every narrative shown is the model's; median 11.6 s a draft (17.5 s at the 95th percentile) on an Apple-silicon laptop, median 91 words. The first full run passed 88 of 89; the one failure was the checker's mistake (the account ID above), not the model's. These are the same 89 cases the prompt and checker were adjusted on, so 89 of 89 is a measure of this set, not a promise for new data; the fallback exists for the drafts that will fail.
**Limits:** the checker checks facts, not judgement: a draft can pass and still describe the pattern poorly, so an analyst still reads every draft. It recognises amounts written with a $ sign and dates written as 2022-09-07 or in words; facts written other ways are not checked, which is why the model is told to copy them exactly.

## 63. Held-out checks: results measured on data they weren't tuned on

**Decision:** a result that was adjusted while looking at its own test cases is re-measured on data that played no part in the adjusting, with the selection fixed before the run and nothing changed afterwards.
**SAR narratives (decision 62) on LI-Small:** the prompt and checker were adjusted on HI-Small's 89 cases, so they were frozen (prompt fingerprint `fcba0794b1e6` in both result files) and run on LI-Small, a separate IBM dataset the SAR work never saw, rebuilt with the hub fix of decision 59. The plan was 100 cases drawn at random with a fixed seed; LI-Small gave only 80 cases (172 alerts), so all 80 were used. `make sar-heldout` writes `results/sar-heldout.json`.
**Finding:** 79 of 80 of the model's drafts pass every check (98.8%; median 11.8 s a draft, 18.7 s at the 95th percentile, median 85 words). The template passes 80 of 80, and the checker catches 720 of 720 planted errors. The one failure is a real model mistake, caught as designed: in case 76 the model copied the receiving account `015680|80EBA2070` as `015688|80EBA2070`, so the template was shown instead. Neither the prompt nor the checker was changed after this run.
**Limits:** 80 cases is small: a 95% interval for the pass rate runs from 93.3% to 99.8% (Wilson). LI-Small's cases are smaller than HI-Small's (most have 1 payment), so it tests copying facts more than describing long chains.
**GNN (decision 61) on 5 more seeds:** decision 61 trained each network once (seed 42) and compared models with separate intervals. `make gnn-seeds` retrains the GNN on Stage 1's inputs and the same network without the graph on seeds 1-5, fixed in advance, with the epoch cap raised from 40 to 80, and compares each run with the trees and with each other on the same resampled test payments (a paired bootstrap). `results/gnn-seeds.json` holds every run.

| Model, test days Sep 7-10 | PR-AUC, mean ± sd over 5 seeds (range) | Ahead of the trees with 95% confidence | Precision at 100 alerts a day, mean (range) |
|---|---|---|---|
| Stage 1 GBT | 0.274 | — | 84.5% |
| Network on Stage 1's inputs, no graph | **0.311** ± 0.027 (0.278–0.346) | 4 of 5 seeds, behind in none | 82.2% (76.0–89.8%) |
| GNN on Stage 1's inputs | 0.296 ± 0.028 (0.260–0.331) | 3 of 5 seeds, behind in none | 79.8% (75.0–83.5%) |

**Finding:** neural networks on Stage 1's inputs rank payments a little better than the trees overall (+0.02 to +0.04 PR-AUC on average), but the graph is not what does it: on the same resamples the no-graph network beats the GNN in 3 seeds, the GNN wins in 1 (by 0.014) and one is a tie. Decision 61's 0.319 was a favourable seed, and its claim that the graph adds to the features does not hold up. The spread between seeds (sd 0.027) is wider than a single run's bootstrap interval suggests, which is why one run wasn't enough. No run reached the new cap of 80 epochs; each stopped when the validation score had not improved for 8. At 100 alerts a day the trees' 84.5% is still within both networks' range, so the trees stay the live model: as good where it matters, 2.8 µs a payment in plain Scala, and no Python.

## 64. Every alert explained: each input's exact share of its score

**Decision:** every alert carries the three inputs that raised its score most, in plain words, with how far each pushed it. The shares are exact Shapley values for the trees (TreeSHAP, path-dependent), computed in plain Scala in `Explain.scala`. The model file now records each node's cover (how many training rows reached it, read from Spark through a small helper in Spark's own package, since the count isn't public); files without covers still load and score, they just can't explain. The 9 payment-format one-hots are added together into one "payment method" driver. Alerts show the drivers in the Alerts and Cases views and in the downloaded case; the SAR template states them, and the local model may use them only by copying the listed phrases, which `SarCheck` verifies like any other fact.
**Why:** reason codes (decision 28) say which hand-written conditions an alert meets, not what the model weighed. An analyst, or an examiner, asking "why did this payment score so high?" needs the model's own answer, and an approximation (sampling SHAP, a surrogate model) can be wrong in ways nobody sees. TreeSHAP is exact for trees and fast enough to run on every alert.
**Evidence:** on 30 random small models, the values match brute-force Shapley values computed over every subset of inputs; a feature the trees never use gets 0. On the exported 120 trees (27,382 nodes), each child's cover adds up exactly to its parent's, the shares plus the baseline add up to the model's log-odds to within 2.7e-14, and the scores still match Spark's to 4.4e-16. Explaining one payment takes 2.3 ms (median), against 3.3 µs to score it, so drivers are computed only for alerts and after the decision-time clock stops: the live decision time is unchanged.
**What the drivers say (HI-Small test days, 335 alerts):** the payment method leads 234 of the 297 laundering alerts and the receiver paying the sender back within 7 days leads the other 63. That matches decision 28's finding that ACH reflects this simulator, where the listed schemes nearly always use ACH, which is a property of the data, not a rule a bank should adopt.
**SAR narratives with drivers (`make sar`, the same 89 cases):** the template passes 89 of 89 and the checker catches 890 of 890 planted errors, including a new kind, a driver phrase the case doesn't have. The local model passes 86 of 89 (median 22.0 s a draft, 114 words, longer because it now explains the scores). Two failures are real miscopied account IDs (cases 26 and 62), caught as designed. The third, case 36, is the checker's mistake: "on September 7, 0249118|814965B00 paid" was read as a date in the year 0249. It is recorded, not fixed, because fixing it after seeing this run would tune the checker on its own test set again. The held-out run of decision 63 was not repeated with drivers, so its 79 of 80 is for narratives without them.
**Limits:** a driver explains the model, not the money: it says which inputs moved this payment's score, measured against the training payments the trees saw (the path-dependent baseline), not that an input causes laundering. Inputs that move together can share credit unevenly. Shares are in log-odds; the console shows them as how many times they multiplied the odds.
