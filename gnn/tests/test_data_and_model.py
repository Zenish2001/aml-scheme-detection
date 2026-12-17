import numpy as np
import torch

from aml_gnn import data
from aml_gnn.model import PaymentScorer, scatter_mean

FEATURES = ["pairPayments7d", "amountPaidUsd"]
SEP1 = 459_096   # hours since 1970 at 2022-09-01 00:00 UTC


def table(n=400, seed=0):
    """A small, shuffled table spread over Sep 1-10, as the Spark pipeline would write it."""
    rng = np.random.default_rng(seed)
    hour = SEP1 + rng.integers(0, 10 * 24, n)
    days = np.array([f"2022-09-{(h - SEP1) // 24 + 1:02d}" for h in hour])
    return {
        "txnId": np.arange(n), "senderAccount": rng.choice(list("ABCDEFGH"), n), "receiverAccount": rng.choice(list("IJKLMNOP"), n),
        "hour": hour, "day": days, "format": rng.choice(data.FORMATS, n), "amountPaidUsd": rng.random(n) * 1e4,
        "isCrossCurrency": rng.integers(0, 2, n), "isSelfTransfer": np.zeros(n, int), "isSameBank": rng.integers(0, 2, n),
        "isLaundering": rng.random(n) < 0.05, "pairPayments7d": rng.integers(0, 5, n),
    }


def test_payments_are_sorted_by_hour_and_indexed():
    p = data.build(table(), FEATURES)
    assert np.all(np.diff(p.hour) >= 0)
    assert p.accounts == 16
    assert p.edge_attr.shape == (400, 9) and p.raw_attr.shape == (400, 11)


def test_features_are_standardized_on_the_training_days_only():
    p = data.build(table(), FEATURES)
    train = p.features[p.period == "train"]
    assert np.allclose(train.mean(axis=0), 0, atol=1e-5)
    assert not np.allclose(p.features[p.period == "test"].mean(axis=0), 0, atol=1e-5)


def test_a_block_never_sees_its_own_payments_or_later_ones():
    p = data.build(table(2000), FEATURES)
    for period in ("train", "validation", "test"):
        for b in data.blocks(p, period):
            hist = p.hour[b.history]
            assert np.all(hist < b.start) and np.all(hist >= b.start - data.HISTORY_HOURS)
            tgt = p.hour[b.targets]
            assert np.all((tgt >= b.start) & (tgt < b.start + data.BLOCK_HOURS))


def test_every_payment_of_a_period_is_in_exactly_one_block():
    p = data.build(table(2000), FEATURES)
    for period in ("train", "validation", "test"):
        rows = np.concatenate([np.arange(b.targets.start, b.targets.stop) for b in data.blocks(p, period)])
        rows = rows[p.period[rows] == period]
        assert sorted(rows) == sorted(np.flatnonzero(p.period == period))


def test_scatter_mean():
    v = torch.tensor([[1.0], [3.0], [5.0]])
    assert scatter_mean(v, torch.tensor([0, 0, 2]), 3).squeeze(1).tolist() == [2.0, 0.0, 5.0]


def test_scores_one_per_payment_with_and_without_the_graph():
    torch.manual_seed(0)
    src, dst = torch.tensor([0, 1, 2, 3]), torch.tensor([1, 2, 3, 0])
    edge_attr, age = torch.rand(4, 9), torch.rand(4)
    targets = torch.rand(3, 11)
    with_graph = PaymentScorer(edge_dim=9, target_dim=11)
    states = with_graph.account_states(5, src, dst, edge_attr, age)
    assert states.shape == (5, 32)
    assert with_graph(targets, torch.tensor([0, 1, 4]), torch.tensor([2, 3, 4]), states).shape == (3,)
    no_graph = PaymentScorer(edge_dim=9, target_dim=11, use_graph=False)
    assert no_graph(targets).shape == (3,)


def test_an_account_with_no_history_still_gets_a_state():
    model = PaymentScorer(edge_dim=9, target_dim=11)
    states = model.account_states(3, torch.tensor([0]), torch.tensor([1]), torch.rand(1, 9), torch.rand(1))
    assert torch.isfinite(states).all()
