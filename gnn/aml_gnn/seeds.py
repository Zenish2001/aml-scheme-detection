"""Does the GNN's lead over the trees survive other random starts? (decision 63)

results/gnn.json trained each network once (seed 42) and capped it at 40 epochs while it was still improving, and
compared the models with separate bootstrap intervals. This trains the two networks that matter, gnn_features and
mlp_features, on SEEDS fixed before any of them ran, with a higher epoch cap, and compares each with the trees on
the same resampled test payments (metrics.paired_bootstrap). Nothing here is tuned on the test days: each run still
keeps the epoch with the best validation PR-AUC, and Sep 6 picks every threshold.

Run from the repository root, after Stage1Main (about 2 hours on an Apple-silicon GPU):
  make gnn-seeds   (or gnn/.venv/bin/python -m aml_gnn.seeds)
"""
from __future__ import annotations

import argparse
import json
import statistics
import time
from pathlib import Path

import numpy as np
import torch

from . import data, metrics
from .train import VARIANTS, Tensors, gbt_scores, measure, run_info, score_period, train_variant

SEEDS = [1, 2, 3, 4, 5]          # fixed before the first run; 42 was the seed of results/gnn.json
NETWORKS = ["gnn_features", "mlp_features"]


def summary(values: list[float]) -> dict:
    return {"mean": statistics.mean(values), "sd": statistics.stdev(values) if len(values) > 1 else 0.0,
            "min": min(values), "max": max(values)}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seeds", default=",".join(map(str, SEEDS)))
    ap.add_argument("--epochs", type=int, default=80)
    ap.add_argument("--patience", type=int, default=8)
    ap.add_argument("--hidden", type=int, default=32)
    ap.add_argument("--layers", type=int, default=2)
    ap.add_argument("--lr", type=float, default=5e-3)
    ap.add_argument("--pos-weight", type=float, default=5.0)
    ap.add_argument("--negative-fraction", type=float, default=0.2)
    ap.add_argument("--device", default="mps" if torch.backends.mps.is_available() else "cpu")
    ap.add_argument("--features", default="data/clean/features_graph")
    ap.add_argument("--scores", default="data/clean/scores")
    ap.add_argument("--out", default="results/gnn-seeds.json")
    args = ap.parse_args()
    log = lambda s: print(s, flush=True)

    p = data.load(args.features)
    x = Tensors(p, torch.device(args.device))
    val_rows, test_rows = np.flatnonzero(p.period == "validation"), np.flatnonzero(p.period == "test")
    test_pos, test_day = p.label[test_rows], p.day[test_rows]
    gbt = gbt_scores(p, args.scores)
    assert np.array_equal(gbt["test"][0], test_rows), "Stage 1's saved scores don't cover the same payments"
    gbt_test = gbt["test"][1]
    gbt_auc = metrics.pr_auc(gbt_test, test_pos)
    log(f"gbt: test PR-AUC {gbt_auc:.4f}")

    runs = []
    for seed in map(int, args.seeds.split(",")):
        args.seed = seed
        test_scores = {}
        for name in NETWORKS:
            log(f"\nseed {seed}, {name}")
            model, history, seconds = train_variant(name, x, args, log)
            rv, sv = score_period(model, x, "validation", VARIANTS[name]["features"])
            rt, st = score_period(model, x, "test", VARIANTS[name]["features"])
            assert np.array_equal(rt, test_rows)
            test_scores[name] = st
            r = measure(name, sv, p.label[rv], st, test_pos, test_day,
                        {"seed": seed, "trainingSeconds": round(seconds), "epochsRun": len(history),
                         "bestEpoch": max(history, key=lambda e: e["validationPrAuc"])["epoch"]})
            r["vsGbt"] = metrics.paired_bootstrap(st, gbt_test, test_pos)
            runs.append(r)
            log(f"{name} seed {seed}: test PR-AUC {r['testPrAuc']:.4f}, minus gbt {r['vsGbt']['difference']:+.4f} "
                f"[{r['vsGbt']['low']:+.4f}, {r['vsGbt']['high']:+.4f}], best epoch {r['bestEpoch']} of {len(history)}")
        runs[-2]["vsMlpFeatures"] = metrics.paired_bootstrap(test_scores["gnn_features"], test_scores["mlp_features"], test_pos)

    by_model = {}
    for name in NETWORKS:
        rs = [r for r in runs if r["model"] == name]
        by_model[name] = {
            "testPrAuc": summary([r["testPrAuc"] for r in rs]),
            "minusGbt": summary([r["vsGbt"]["difference"] for r in rs]),
            "seedsAheadOfGbtWith95": sum(r["vsGbt"]["low"] > 0 for r in rs),
            "seedsBehindGbtWith95": sum(r["vsGbt"]["high"] < 0 for r in rs),
            "precisionAt100": summary([r["alertBudgets"][2]["precision"] for r in rs]),
            "epochCapReached": sum(r["epochsRun"] == args.epochs for r in rs),
        }
        log(f"\n{name}: test PR-AUC {by_model[name]['testPrAuc']['mean']:.4f} ± {by_model[name]['testPrAuc']['sd']:.4f} "
            f"over {len(rs)} seeds; ahead of gbt (95%) in {by_model[name]['seedsAheadOfGbtWith95']}, "
            f"behind in {by_model[name]['seedsBehindGbtWith95']}")

    out = {
        "run": run_info(args.device),
        "question": "does gnn_features beat Stage 1's trees on other random starts, compared on the same resampled payments?",
        "seeds": [int(s) for s in args.seeds.split(",")],
        "settings": {k: getattr(args, k) for k in ("epochs", "patience", "hidden", "layers", "lr", "pos_weight", "negative_fraction")},
        "gbt": {"testPrAuc": gbt_auc},
        "summary": by_model,
        "runs": runs,
    }
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(out, indent=2) + "\n")
    log(f"\nSaved {args.out}")


if __name__ == "__main__":
    main()
