# `common`: shared, plain Scala

Code used by both the batch side and the live side, so both give exactly the same answers. It has no Spark and no Akka; its one library is Scala's parser combinators.

| File | What it does |
|---|---|
| `RuleParser.scala` | Parses the rules language with parser combinators |
| `Rules.scala` | Evaluates a parsed rule on one payment's features |
| `Reasons.scala` | Turns matching rules into reasons, filling in values such as `{senderMinutesSinceReceived}` |
| `ScoringModel.scala` | Reads the exported gradient-boosted trees and scores a payment, identical to Spark |
| `Explain.scala` | Exact TreeSHAP: how much each input raised or lowered one payment's score, in words (decision 64) |
| `FeatureEngine.scala` | Computes all 34 features one payment at a time, identical to Spark on 16,896,285 values |
| `Cases.scala` | Groups alerts into cases and names each by its shape (fan-out, fan-in, cycle and so on) |
| `IbmCsv.scala` | Reads a CSV in IBM's format, for the dashboard's uploads |

## The rules language

Rules live in [`rules/`](../rules) and are read on every run, so changing one never needs recompiling:

```
# A # starts a comment
rule "New payee, over $5,000":
  pairPayments7d == 0 and amountPaidUsd > 5000

rule "A network shape: loop or go-between":
  reciprocal7d > 0 or cyclePaths7d > 0 or scatterGatherPaths7d > 0
```

The grammar, from loosest to tightest binding:

```
rules      = rule*
rule       = "rule" "name in quotes" ":" condition
condition  = allOf ("or" allOf)*
allOf      = negated ("and" negated)*
negated    = "not" negated | simple
simple     = "(" condition ")" | comparison
comparison = feature (== | != | > | >= | < | <=) value
value      = number | "text in quotes"
```

The features are the columns described in [docs/data.md](../docs/data.md). A rule runs as a Spark column in `batch` and as plain Scala in `monitor`; a test checks the two always agree.

- `rules/aml.rules`: the hand-written rules the model is compared with.
- `rules/reasons.rules`: the reasons shown with alerts. A reason is kept only if its lift on the training days is at least 1.5×.

## Tests

`sbt common/test` runs 46 tests: the parser (including bad input), rule evaluation, reasons, the tree model, its explanations (against brute-force Shapley values), the feature engine, cases and the CSV reader.
