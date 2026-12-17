"""The same measures as the Scala side (batch/.../Confidence.scala and Stage1.scala), in NumPy.

pr_auc is the exact area under the precision-recall curve, built like Spark's evaluator (one point per distinct
score, starting at recall 0 with the first precision, trapezoids between points) but without its 1,000 bins, so it
matches Confidence.prAuc in Scala. A test checks both give the same value on the same scores.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np


@dataclass(frozen=True)
class Interval:
    low: float
    high: float

    def as_dict(self) -> dict:
        return {"low": self.low, "high": self.high}


@dataclass(frozen=True)
class Ranked:
    """Scores and labels sorted by score, highest first, with where each run of equal scores ends."""
    scores: np.ndarray
    positive: np.ndarray
    group_ends: np.ndarray   # index of the last item of each run of equal scores


def rank(scores: np.ndarray, positive: np.ndarray) -> Ranked:
    order = np.argsort(-scores, kind="stable")
    s = np.asarray(scores, dtype=np.float64)[order]
    p = np.asarray(positive, dtype=bool)[order]
    ends = np.flatnonzero(np.append(s[1:] != s[:-1], True))
    return Ranked(s, p, ends)


def weighted_pr_auc(r: Ranked, weights: np.ndarray | None = None) -> float:
    w = np.ones(len(r.scores), dtype=np.int64) if weights is None else weights.astype(np.int64)
    tp = np.cumsum(w * r.positive)[r.group_ends]
    fp = np.cumsum(w * ~r.positive)[r.group_ends]
    total_positive = tp[-1] if len(tp) else 0
    if total_positive == 0:
        return float("nan")
    keep = (tp + fp) > 0                 # a threshold whose transactions all have weight 0 adds no point
    tp, fp = tp[keep], fp[keep]
    recall = tp / total_positive
    precision = tp / (tp + fp)
    prev_recall = np.concatenate(([0.0], recall[:-1]))
    prev_precision = np.concatenate(([precision[0]], precision[:-1]))
    return float(np.sum((recall - prev_recall) * (precision + prev_precision) / 2))


def pr_auc(scores: np.ndarray, positive: np.ndarray) -> float:
    return weighted_pr_auc(rank(scores, positive))


def bootstrap_pr_auc(r: Ranked, resamples: int = 200, seed: int = 42) -> Interval:
    """95% interval from resampling transactions with Poisson(1) weights, as Confidence.bootstrapPrAuc does."""
    rng = np.random.default_rng(seed)
    values = [weighted_pr_auc(r, rng.poisson(1.0, len(r.scores))) for _ in range(resamples)]
    values = np.sort([v for v in values if not math.isnan(v)])
    return Interval(float(np.quantile(values, 0.025)), float(np.quantile(values, 0.975)))


def wilson(successes: int, trials: int, z: float = 1.96) -> Interval:
    if trials == 0:
        return Interval(0.0, 1.0)
    n, p = float(trials), successes / trials
    centre = (p + z * z / (2 * n)) / (1 + z * z / n)
    spread = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return Interval(max(0.0, centre - spread), min(1.0, centre + spread))


def at_daily_budget(scores: np.ndarray, positive: np.ndarray, day: np.ndarray, per_day: int) -> dict:
    """The per_day highest-scored transactions of each day become alerts, as Stage1.atDailyBudget."""
    alerts = caught = 0
    for d in np.unique(day):
        idx = np.flatnonzero(day == d)
        top = idx[np.argsort(-scores[idx], kind="stable")[:per_day]]
        alerts += len(top)
        caught += int(positive[top].sum())
    laundering = int(positive.sum())
    return {
        "alertsPerDay": per_day, "alerts": alerts, "caught": caught, "laundering": laundering,
        "recall": caught / laundering if laundering else 0.0,
        "precision": caught / alerts if alerts else 0.0,
        "precision95": wilson(caught, alerts).as_dict(),
    }


def best_f1_threshold(scores: np.ndarray, positive: np.ndarray) -> float:
    """The score threshold with the highest F1 for laundering; chosen on the validation day, never on the test days."""
    r = rank(scores, positive)
    tp = np.cumsum(r.positive)[r.group_ends]
    fp = np.cumsum(~r.positive)[r.group_ends]
    total = tp[-1]
    f1 = 2 * tp / (tp + fp + total)
    return float(r.scores[r.group_ends[int(np.argmax(f1))]])


def f1_at(scores: np.ndarray, positive: np.ndarray, threshold: float) -> dict:
    flagged = scores >= threshold
    tp = int((flagged & positive).sum())
    fp = int((flagged & ~positive).sum())
    fn = int((~flagged & positive).sum())
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"threshold": threshold, "flagged": tp + fp, "precision": precision, "recall": recall, "f1": f1}


def paired_bootstrap(scores_a: np.ndarray, scores_b: np.ndarray, positive: np.ndarray,
                     resamples: int = 200, seed: int = 42) -> dict:
    """How much model A's PR-AUC beats model B's on the same payments, resampled together: each resample gives
    both models the same Poisson(1) weights, so the interval is for the difference itself, not two separate ones."""
    a, b = rank(scores_a, positive), rank(scores_b, positive)
    order_a, order_b = np.argsort(-scores_a, kind="stable"), np.argsort(-scores_b, kind="stable")
    rng = np.random.default_rng(seed)
    diffs = []
    for _ in range(resamples):
        w = rng.poisson(1.0, len(positive))
        d = weighted_pr_auc(a, w[order_a]) - weighted_pr_auc(b, w[order_b])
        if not math.isnan(d):
            diffs.append(d)
    diffs = np.sort(diffs)
    return {"difference": weighted_pr_auc(a) - weighted_pr_auc(b),
            "low": float(np.quantile(diffs, 0.025)), "high": float(np.quantile(diffs, 0.975)),
            "shareAhead": float(np.mean(diffs > 0))}
