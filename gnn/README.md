# GNN baseline

A directed GraphSAGE that scores each payment from its two accounts' neighbourhoods, measured against Stage 1 on the same HI-Small payments, split and metrics. Plain PyTorch; no Spark. The reasoning and the full comparison are in [decision 61](../docs/decisions.md#61-a-graph-neural-network-as-a-second-model-measured-on-the-same-days).

## Results (test days Sep 7–10, from [`results/gnn.json`](../results/gnn.json))

| Model | PR-AUC (95% interval) | Precision at 100 alerts a day |
|---|---|---|
| Stage 1 GBT | 0.274 (0.253–0.293) | 84.5% |
| MLP on Stage 1's inputs, no graph | 0.287 (0.267–0.308) | 75.8% |
| GNN on raw payment fields only | 0.169 (0.154–0.186) | 46.0% |
| GNN on Stage 1's inputs | **0.319** (0.298–0.341) | 80.2% |

That was one seed. On 5 more ([decision 63](../docs/decisions.md#63-held-out-checks-results-measured-on-data-they-werent-tuned-on), [`results/gnn-seeds.json`](../results/gnn-seeds.json)), compared with the trees on the same resampled payments:

| Model | PR-AUC, mean ± sd over seeds 1–5 | Precision at 100 alerts a day, mean |
|---|---|---|
| Stage 1 GBT | 0.274 | 84.5% |
| MLP on Stage 1's inputs, no graph | **0.311** ± 0.027 | 82.2% |
| GNN on Stage 1's inputs | 0.296 ± 0.028 | 79.8% |

The networks rank a little better than the trees overall, but the graph doesn't reliably add to the hand-made features: the no-graph network beat the GNN in 3 of 5 seeds. Seed 42's 0.319 was a favourable draw.

## How it avoids look-ahead

Payments are scored in 6-hour blocks. The graph for a block is built from the payments of the 168 hours before it, never the block itself (`data.blocks`, tested in `tests/test_data_and_model.py`). Inputs are standardised on the training days; the epoch kept is the best on the validation day, Sep 6.

## Files

| File | Contents |
|---|---|
| `aml_gnn/data.py` | Loads `data/clean/hi-small/features_graph`, builds edge and node inputs, cuts the blocks |
| `aml_gnn/model.py` | `DirectedSageLayer` (separate in- and out-messages, edge features, residual) and `PaymentScorer` |
| `aml_gnn/train.py` | Trains the three variants, re-measures Stage 1's saved scores, writes `results/gnn.json` |
| `aml_gnn/seeds.py` | Retrains the two networks on seeds 1–5, compares each with Stage 1 on the same resamples, writes `results/gnn-seeds.json` |
| `aml_gnn/metrics.py` | Exact PR-AUC, bootstrap, paired bootstrap and Wilson intervals, precision at daily budgets; the same definitions as `batch/.../Confidence.scala` |

## Run it

Needs `make results` first (the features and Stage 1's scores).

```bash
make gnn-setup   # Python 3.12 venv in gnn/.venv with PyTorch
make gnn-test    # 16 tests, no data needed
make gnn         # about 75 minutes on an Apple-silicon GPU; peak memory about 7 GB
make gnn-seeds   # the two networks on 5 more seeds, about 2 hours
```
