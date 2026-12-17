import numpy as np
import pytest

from aml_gnn import metrics


def test_perfect_ranking_scores_one():
    assert metrics.pr_auc(np.array([0.9, 0.8, 0.2, 0.1]), np.array([1, 1, 0, 0], bool)) == 1.0


# The same two examples are in ConfidenceSpec.scala, so Python and Scala are pinned to the same answers.
def test_worked_example():
    # thresholds 0.9, 0.8, 0.7, 0.6 give (recall, precision) (.5, 1), (.5, .5), (1, 2/3), (1, .5)
    auc = metrics.pr_auc(np.array([0.9, 0.8, 0.7, 0.6]), np.array([1, 0, 1, 0], bool))
    assert auc == pytest.approx(0.5 + 0.5 * (0.5 + 2 / 3) / 2)


def test_ties_are_one_threshold():
    auc = metrics.pr_auc(np.array([0.9, 0.9, 0.1]), np.array([1, 0, 1], bool))
    assert auc == pytest.approx(0.25 + 0.5 * (0.5 + 2 / 3) / 2)


def test_weights_of_one_or_two_change_nothing():
    rng = np.random.default_rng(0)
    s, y = rng.random(500), rng.random(500) < 0.1
    r = metrics.rank(s, y)
    assert metrics.weighted_pr_auc(r, np.ones(500)) == pytest.approx(metrics.weighted_pr_auc(r))
    assert metrics.weighted_pr_auc(r, np.full(500, 2)) == pytest.approx(metrics.weighted_pr_auc(r))


def test_bootstrap_surrounds_the_estimate_and_repeats():
    rng = np.random.default_rng(1)
    y = rng.random(5000) < 0.1
    s = rng.random(5000) + 0.5 * y
    r = metrics.rank(s, y)
    ci = metrics.bootstrap_pr_auc(r, resamples=100)
    assert ci.low < metrics.weighted_pr_auc(r) < ci.high
    assert ci == metrics.bootstrap_pr_auc(r, resamples=100)


def test_wilson_matches_the_scala_values():
    ci = metrics.wilson(84, 100)
    assert ci.low == pytest.approx(0.7558, abs=1e-3)
    assert ci.high == pytest.approx(0.8991, abs=1e-3)
    assert metrics.wilson(0, 0) == metrics.Interval(0.0, 1.0)


def test_daily_budget_takes_the_top_of_each_day():
    scores = np.array([0.9, 0.8, 0.1, 0.7, 0.6, 0.5])
    positive = np.array([1, 0, 1, 0, 1, 0], bool)
    day = np.array(["a", "a", "a", "b", "b", "b"])
    r = metrics.at_daily_budget(scores, positive, day, 1)
    assert (r["alerts"], r["caught"], r["laundering"]) == (2, 1, 3)
    assert r["precision"] == 0.5


def test_best_f1_threshold_and_f1():
    scores = np.array([0.9, 0.8, 0.3, 0.2])
    positive = np.array([1, 1, 0, 1], bool)
    t = metrics.best_f1_threshold(scores, positive)
    assert t == 0.2                                   # all 3 caught, 1 false alarm: F1 6/7, above 0.8 at 0.8
    assert metrics.f1_at(scores, positive, t)["f1"] == pytest.approx(6 / 7)
    assert metrics.f1_at(scores, positive, 0.8)["f1"] == pytest.approx(0.8)


def test_paired_bootstrap_is_zero_for_a_model_against_itself_and_finds_a_real_gap():
    rng = np.random.default_rng(2)
    y = rng.random(5000) < 0.1
    weak = rng.random(5000) + 0.3 * y
    strong = rng.random(5000) + 1.0 * y
    same = metrics.paired_bootstrap(weak, weak, y, resamples=50)
    assert same["difference"] == same["low"] == same["high"] == 0.0 and same["shareAhead"] == 0.0
    gap = metrics.paired_bootstrap(strong, weak, y, resamples=50)
    assert 0 < gap["low"] < gap["difference"] < gap["high"] and gap["shareAhead"] == 1.0
    weights_same_for_both = metrics.paired_bootstrap(weak, weak.copy(), y, resamples=50)
    assert weights_same_for_both["high"] == 0.0
