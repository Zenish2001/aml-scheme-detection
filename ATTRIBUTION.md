# Sources and attribution

Everything in this project that I did not write myself is listed here.

## Libraries
- Apache Spark (SQL, MLlib), Apache License 2.0
- Akka 2.8.8 (typed actors, Streams) and Akka HTTP 10.5.3
- TableParser 1.7.2, by Prof. Robin Hillyard: https://github.com/rchillyard/TableParser (used in `EllipticTables`, following its Movie example)
- scala-parser-combinators, ScalaTest

## Data
- IBM Transactions for Anti Money Laundering (AML), Kaggle (IBM Research and ETH Zurich). E. Altman et al., arXiv:2306.16424
- Elliptic Bitcoin dataset. M. Weber et al., "Anti-Money Laundering in Bitcoin," KDD Workshop, 2019
- Exchange rates: derived from the IBM data's own cross-currency payments (docs/decisions.md, decision 7), not downloaded

## Code adapted from elsewhere
<!-- File, what was adapted, and the source (course repo, documentation, Stack Overflow link…). -->

## AI assistance
<!-- Record which tool, for what, and in which files. -->
- Claude Code: the analyst-console redesign of `monitor/src/main/resources/dashboard/index.html` (triage, account lookup, themes), `EllipticTables` and its spec, and updates to the README and decisions 50–53. Reviewed and tested by the team.
