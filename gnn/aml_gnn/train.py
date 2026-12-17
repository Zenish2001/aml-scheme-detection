"""Trains the GNN baselines, compares them with the Stage 1 trees on the same days and measures, and writes
results/gnn.json (decision 61).

Models, all scored on every payment of Sep 7-10 and chosen on Sep 6 only:
  gbt            Stage 1's gradient-boosted trees: its saved scores (data/clean/scores), measured here again
  mlp_features   the Stage 1 inputs, no graph: the same network as below with the account states left out
  gnn_raw        the graph, plus each payment's raw fields only (amount, format, currencies, bank): no hand-made features
  gnn_features   the graph plus the Stage 1 inputs

Run from the repository root, after Stage1Main:  make gnn   (or gnn/.venv/bin/python -m aml_gnn.train)
"""
from __future__ import annotations

import argparse
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow.dataset as ds
import torch
from torch import nn

from . import data, metrics
from .model import PaymentScorer

DAILY_BUDGETS = [25, 50, 100, 250]
VARIANTS = {
    "mlp_features": dict(use_graph=False, features=True),
    "gnn_raw": dict(use_graph=True, features=False),
    "gnn_features": dict(use_graph=True, features=True),
}


class Tensors:
    """The payments as tensors, once, on the chosen device."""

    def __init__(self, p: data.Payments, device: torch.device):
        self.p = p
        t = lambda a: torch.from_numpy(np.ascontiguousarray(a)).to(device)
        self.src, self.dst, self.hour = t(p.src), t(p.dst), t(p.hour)
        self.edge_attr = t(p.edge_attr)
        self.raw = t(p.raw_attr)
        self.with_features = torch.cat([self.raw, t(p.features)], dim=1)
        self.label = t(p.label.astype(np.float32))


def states_for(model: PaymentScorer, x: Tensors, block: data.Block) -> torch.Tensor | None:
    if not model.use_graph:
        return None
    h = block.history
    age = (block.start - x.hour[h]).float() / data.HISTORY_HOURS
    return model.account_states(x.p.accounts, x.src[h], x.dst[h], x.edge_attr[h], age)


def score_period(model: PaymentScorer, x: Tensors, period: str, use_features: bool) -> tuple[np.ndarray, np.ndarray]:
    """Scores every payment of `period`; returns their row indices and scores."""
    model.eval()
    rows, scores = [], []
    inputs = x.with_features if use_features else x.raw
    with torch.no_grad():
        for b in data.blocks(x.p, period):
            idx = np.arange(b.targets.start, b.targets.stop)
            idx = idx[x.p.period[idx] == period]
            if len(idx) == 0:
                continue
            states = states_for(model, x, b)
            t = torch.from_numpy(idx).to(x.src.device)
            s = torch.sigmoid(model(inputs[t], x.src[t], x.dst[t], states))
            rows.append(idx)
            scores.append(s.cpu().numpy().astype(np.float64))
    return np.concatenate(rows), np.concatenate(scores)


def train_variant(name: str, x: Tensors, args, log) -> tuple[PaymentScorer, list[dict], float]:
    cfg = VARIANTS[name]
    torch.manual_seed(args.seed)
    rng = np.random.default_rng(args.seed)
    inputs = x.with_features if cfg["features"] else x.raw
    model = PaymentScorer(edge_dim=x.edge_attr.shape[1], target_dim=inputs.shape[1], hidden=args.hidden,
                          layers=args.layers, use_graph=cfg["use_graph"]).to(x.src.device)
    optimiser = torch.optim.Adam(model.parameters(), lr=args.lr, weight_decay=1e-5)
    loss_fn = nn.BCEWithLogitsLoss(pos_weight=torch.tensor(args.pos_weight, device=x.src.device))
    train_blocks = data.blocks(x.p, "train")
    val_label = None

    history, best_auc, best_state, since_best = [], -1.0, None, 0
    started = time.time()
    for epoch in range(1, args.epochs + 1):
        model.train()
        t0, total = time.time(), 0.0
        for i in rng.permutation(len(train_blocks)):
            b = train_blocks[i]
            idx = np.arange(b.targets.start, b.targets.stop)
            idx = idx[x.p.period[idx] == "train"]
            # every laundering payment, and a fresh NEGATIVE_FRACTION of the normal ones each epoch (as decision 22)
            keep = x.p.label[idx] | (rng.random(len(idx)) < args.negative_fraction)
            idx = idx[keep]
            if len(idx) == 0:
                continue
            t = torch.from_numpy(idx).to(x.src.device)
            states = states_for(model, x, b)
            loss = loss_fn(model(inputs[t], x.src[t], x.dst[t], states), x.label[t])
            optimiser.zero_grad()
            loss.backward()
            optimiser.step()
            total += float(loss) * len(idx)

        rows, scores = score_period(model, x, "validation", cfg["features"])
        val_auc = metrics.pr_auc(scores, x.p.label[rows])
        history.append({"epoch": epoch, "validationPrAuc": val_auc, "seconds": round(time.time() - t0, 1)})
        log(f"  {name} epoch {epoch:2d}: validation PR-AUC {val_auc:.4f}  ({time.time() - t0:.0f} s)")
        if val_auc > best_auc:
            best_auc, since_best = val_auc, 0
            best_state = {k: v.detach().clone() for k, v in model.state_dict().items()}
        else:
            since_best += 1
            if since_best >= args.patience:
                break
    model.load_state_dict(best_state)
    return model, history, time.time() - started


def measure(name: str, val_scores, val_pos, test_scores, test_pos, test_day, extra: dict | None = None) -> dict:
    """Every measure for one model: chosen-threshold F1 uses the validation day only."""
    ranked = metrics.rank(test_scores, test_pos)
    threshold = metrics.best_f1_threshold(val_scores, val_pos)
    out = {
        "model": name,
        "validationPrAuc": metrics.pr_auc(val_scores, val_pos),
        "testPrAuc": metrics.weighted_pr_auc(ranked),
        "testPrAuc95": metrics.bootstrap_pr_auc(ranked).as_dict(),
        "alertBudgets": [metrics.at_daily_budget(test_scores, test_pos, test_day, k) for k in DAILY_BUDGETS],
        "launderingF1": metrics.f1_at(test_scores, test_pos, threshold),
    }
    out.update(extra or {})
    return out


def gbt_scores(p: data.Payments, folder: str) -> dict[str, np.ndarray]:
    """Stage 1's saved scores, lined up with the payments' row order."""
    t = ds.dataset(folder, format="parquet", partitioning="hive").to_table(columns=["txnId", "period", "score"])
    ids, periods, scores = (t[c].to_numpy(zero_copy_only=False) for c in ("txnId", "period", "score"))
    row_of = {int(v): i for i, v in enumerate(p.txn_id)}
    out = {}
    for period in ("validation", "test"):
        m = periods == period
        rows = np.array([row_of[int(v)] for v in ids[m]])
        order = np.argsort(rows)
        out[period] = (rows[order], scores[m][order])
    return out


def run_info(device: str) -> dict:
    def git(*a):
        try:
            return subprocess.run(["git", *a], capture_output=True, text=True, check=True).stdout.strip()
        except Exception:
            return ""
    return {"finishedAt": datetime.now(timezone.utc).isoformat(), "commit": git("rev-parse", "--short", "HEAD") or "unknown",
            "changedFiles": bool(git("status", "--porcelain", "--untracked-files=no")),
            "torch": torch.__version__, "device": device}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--variants", default=",".join(VARIANTS))
    ap.add_argument("--epochs", type=int, default=40)
    ap.add_argument("--patience", type=int, default=8)
    ap.add_argument("--hidden", type=int, default=32)
    ap.add_argument("--layers", type=int, default=2)
    ap.add_argument("--lr", type=float, default=5e-3)
    ap.add_argument("--pos-weight", type=float, default=5.0)
    ap.add_argument("--negative-fraction", type=float, default=0.2)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--device", default="mps" if torch.backends.mps.is_available() else "cpu")
    ap.add_argument("--features", default="data/clean/features_graph")
    ap.add_argument("--scores", default="data/clean/scores")
    ap.add_argument("--out", default="results/gnn.json")
    args = ap.parse_args()

    log = lambda s: print(s, flush=True)
    torch.set_num_threads(max(1, torch.get_num_threads()))
    t0 = time.time()
    p = data.load(args.features)
    log(f"Loaded {len(p):,} payments between {p.accounts:,} accounts, {len(p.feature_names)} Stage 1 inputs "
        f"({time.time() - t0:.0f} s)")
    x = Tensors(p, torch.device(args.device))

    val_rows = np.flatnonzero(p.period == "validation")
    test_rows = np.flatnonzero(p.period == "test")
    test_day = p.day[test_rows]
    results = []

    gbt = gbt_scores(p, args.scores)
    assert np.array_equal(gbt["test"][0], test_rows) and np.array_equal(gbt["validation"][0], val_rows), \
        "Stage 1's saved scores don't cover the same payments; rerun Stage1Main first"
    results.append(measure("gbt", gbt["validation"][1], p.label[val_rows], gbt["test"][1], p.label[test_rows],
                           test_day, {"source": "Stage1Main's saved scores"}))
    log(f"gbt: test PR-AUC {results[-1]['testPrAuc']:.4f} (results/stage1.json should say the same)")

    for name in args.variants.split(","):
        log(f"\nTraining {name}...")
        model, history, seconds = train_variant(name, x, args, log)
        rv, sv = score_period(model, x, "validation", VARIANTS[name]["features"])
        rt, st = score_period(model, x, "test", VARIANTS[name]["features"])
        assert np.array_equal(rv, val_rows) and np.array_equal(rt, test_rows)
        params = sum(t.numel() for t in model.parameters())
        results.append(measure(name, sv, p.label[rv], st, p.label[rt], test_day,
                               {"parameters": params, "trainingSeconds": round(seconds), "epochs": history}))
        r = results[-1]
        log(f"{name}: test PR-AUC {r['testPrAuc']:.4f} [{r['testPrAuc95']['low']:.4f}, {r['testPrAuc95']['high']:.4f}], "
            f"precision at 100 a day {r['alertBudgets'][2]['precision']:.1%}, F1 {r['launderingF1']['f1']:.3f}")

    out = {
        "run": run_info(args.device),
        "data": "IBM AML HI-Small",
        "split": {"train": f"to {data.TRAIN_END}", "validation": data.VALIDATION_DAY, "test": f"to {data.TEST_END}"},
        "graph": {"history": f"payments in the {data.HISTORY_HOURS} hours before each block, never the block itself",
                  "blockHours": data.BLOCK_HOURS, "accounts": p.accounts},
        "settings": {k: getattr(args, k) for k in ("epochs", "patience", "hidden", "layers", "lr", "pos_weight",
                                                   "negative_fraction", "seed")},
        "stage1Inputs": p.feature_names,
        "testTransactions": int(len(test_rows)),
        "models": results,
    }
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(out, indent=2) + "\n")
    log(f"\nSaved {args.out}")


if __name__ == "__main__":
    main()
