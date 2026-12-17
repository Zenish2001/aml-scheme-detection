"""Loads the payments the Spark pipeline wrote (data/clean/features_graph) and cuts them into time blocks.

Causality is the whole point of this file. Payments are scored in blocks of BLOCK_HOURS hours. For the block that
starts at hour H, the graph is every payment in [H - HISTORY_HOURS, H): the 7 days before, never the block itself
and never anything later. That is the same "whole hours before" rule the Spark features follow (decision 12),
coarsened to blocks so that one graph serves a few hours of payments. IBM's own GNN benchmark instead lets test
payments see the whole test period, future payments included; we don't.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pyarrow.dataset as ds

HISTORY_HOURS = 7 * 24
BLOCK_HOURS = 6
FORMATS = ["ACH", "Bitcoin", "Cash", "Cheque", "Credit Card", "Reinvestment", "Wire"]

TRAIN_END = "2022-09-05"
VALIDATION_DAY = "2022-09-06"
TEST_END = "2022-09-10"


def period_of(day: np.ndarray) -> np.ndarray:
    """train, validation, test or tail, by day, as Stage1.period."""
    return np.select(
        [day <= TRAIN_END, day == VALIDATION_DAY, day <= TEST_END],
        ["train", "validation", "test"], default="tail")


def stage1_inputs(results_path: str | Path = "results/stage1.json") -> list[str]:
    """The numeric inputs of the chosen Stage 1 model, read from its own results, so both sides use the same."""
    importances = json.loads(Path(results_path).read_text())["importances"]
    return [i["input"] for i in importances if not i["input"].startswith("format=")]


def signed_log(x: np.ndarray) -> np.ndarray:
    return np.sign(x) * np.log1p(np.abs(x))


@dataclass
class Payments:
    """Every payment, sorted by hour. Arrays share one index."""
    txn_id: np.ndarray
    src: np.ndarray          # account index of the sender
    dst: np.ndarray          # account index of the receiver
    hour: np.ndarray         # hours since 1970, as Features.hourOf
    day: np.ndarray          # "2022-09-07"
    period: np.ndarray
    label: np.ndarray        # True for laundering
    edge_attr: np.ndarray    # what a payment carries when it is a message in the graph (float32)
    raw_attr: np.ndarray     # the payment's own raw fields, for scoring it (float32)
    features: np.ndarray     # the Stage 1 inputs, signed-log then standardized on the training days (float32)
    feature_names: list[str]
    accounts: int

    def __len__(self) -> int:
        return len(self.txn_id)


def build(columns: dict[str, np.ndarray], feature_names: list[str]) -> Payments:
    """Turns raw columns into model-ready arrays. Kept apart from reading Parquet so tests can feed small tables."""
    order = np.argsort(columns["hour"], kind="stable")
    col = {k: np.asarray(v)[order] for k, v in columns.items()}

    accounts, inverse = np.unique(np.concatenate([col["senderAccount"], col["receiverAccount"]]), return_inverse=True)
    n = len(order)
    src, dst = inverse[:n].astype(np.int64), inverse[n:].astype(np.int64)

    fmt = np.stack([(col["format"] == f) for f in FORMATS], axis=1).astype(np.float32)
    log_usd = (np.log1p(col["amountPaidUsd"]) / 10).astype(np.float32)[:, None]
    cross = col["isCrossCurrency"].astype(np.float32)[:, None]
    edge_attr = np.hstack([log_usd, fmt, cross])
    raw_attr = np.hstack([log_usd, fmt, cross, col["isSelfTransfer"].astype(np.float32)[:, None],
                          col["isSameBank"].astype(np.float32)[:, None]])

    day = col["day"].astype(str)
    period = period_of(day)
    feats = signed_log(np.stack([col[f].astype(np.float64) for f in feature_names], axis=1))
    train = period == "train"
    mean, std = feats[train].mean(axis=0), feats[train].std(axis=0)
    features = ((feats - mean) / np.where(std > 0, std, 1.0)).astype(np.float32)

    return Payments(
        txn_id=col["txnId"].astype(np.int64), src=src, dst=dst, hour=col["hour"].astype(np.int64), day=day,
        period=period, label=col["isLaundering"].astype(bool), edge_attr=edge_attr, raw_attr=raw_attr,
        features=features, feature_names=feature_names, accounts=len(accounts))


def load(folder: str | Path = "data/clean/features_graph", results_path: str | Path = "results/stage1.json") -> Payments:
    names = stage1_inputs(results_path)
    wanted = sorted(set(["txnId", "senderAccount", "receiverAccount", "hour", "day", "format", "amountPaidUsd",
                         "isCrossCurrency", "isSelfTransfer", "isSameBank", "isLaundering"] + names))
    table = ds.dataset(str(folder), format="parquet", partitioning="hive").to_table(columns=wanted)
    return build({c: table[c].to_numpy(zero_copy_only=False) for c in wanted}, names)


@dataclass(frozen=True)
class Block:
    start: int                 # first hour of the block
    history: slice             # payments in [start - HISTORY_HOURS, start): the graph
    targets: slice             # payments in [start, start + BLOCK_HOURS): the ones scored

    def history_hours(self, hour: np.ndarray) -> np.ndarray:
        return hour[self.history]


def blocks(p: Payments, period: str) -> list[Block]:
    """Every block that holds at least one payment of `period`. Payments are sorted by hour, so slices suffice."""
    hours = p.hour[p.period == period]
    if len(hours) == 0:
        return []
    out = []
    for start in range(int(hours.min()) // BLOCK_HOURS * BLOCK_HOURS, int(hours.max()) + 1, BLOCK_HOURS):
        lo, hi, end = np.searchsorted(p.hour, [start - HISTORY_HOURS, start, start + BLOCK_HOURS])
        if end > hi:
            out.append(Block(start, slice(int(lo), int(hi)), slice(int(hi), int(end))))
    return out
