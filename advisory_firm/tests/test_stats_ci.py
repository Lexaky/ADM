"""Unit-тесты статистического модуля analytics_firm.stats_ci (чистый stdlib, без БД)."""
import json
import math
import statistics

import pytest

from analytics_firm import stats_ci


# ---------- normalize_confidence ----------

@pytest.mark.parametrize("raw,expected", [
    (None, 0.95),
    ("", 0.95),
    (0.80, 0.80),
    (0.90, 0.90),
    (0.95, 0.95),
    (0.99, 0.99),
    ("0.90", 0.90),
    ("0.95", 0.95),
    ("0.99", 0.99),
    (80, 0.80),
    (90, 0.90),
    (95, 0.95),
    (99, 0.99),
    ("95", 0.95),
])
def test_normalize_confidence_valid(raw, expected):
    assert stats_ci.normalize_confidence(raw) == expected


@pytest.mark.parametrize("bad", [
    0.0,
    -0.95,
    0.50,
    0.7999,
    0.9901,
    1.0,
    1.5,
    79,
    100,
    105,
    "abc",
    float("nan"),
    float("inf"),
    float("-inf"),
    True,
    False,
])
def test_normalize_confidence_invalid(bad):
    with pytest.raises(ValueError):
        stats_ci.normalize_confidence(bad)


# ---------- regularized_incomplete_beta, t_cdf, t_pvalue, t_critical ----------

def test_regularized_incomplete_beta_identities():
    assert stats_ci.regularized_incomplete_beta(2.0, 3.0, 0.0) == 0.0
    assert stats_ci.regularized_incomplete_beta(2.0, 3.0, -0.5) == 0.0
    assert stats_ci.regularized_incomplete_beta(2.0, 3.0, 1.0) == 1.0
    assert stats_ci.regularized_incomplete_beta(2.0, 3.0, 1.5) == 1.0
    # I_x(1, 1) = x
    for x in (0.1, 0.25, 0.5, 0.75, 0.9):
        assert stats_ci.regularized_incomplete_beta(1.0, 1.0, x) == pytest.approx(x, abs=1e-12)
    # Симметрия I_x(a, b) + I_{1-x}(b, a) = 1
    for a, b, x in ((0.5, 0.5, 0.25), (2.5, 0.5, 0.3), (10.0, 3.0, 0.7), (50.0, 0.5, 0.9)):
        s = (
            stats_ci.regularized_incomplete_beta(a, b, x)
            + stats_ci.regularized_incomplete_beta(b, a, 1.0 - x)
        )
        assert s == pytest.approx(1.0, abs=1e-12)
    with pytest.raises(ValueError):
        stats_ci.regularized_incomplete_beta(0.0, 1.0, 0.5)
    with pytest.raises(ValueError):
        stats_ci.regularized_incomplete_beta(1.0, -1.0, 0.5)


@pytest.mark.parametrize("df,conf,expected", [
    # Табличные двусторонние критические значения Стьюдента t_{1-alpha/2, df}
    (1, 0.90, 6.313751514800932),
    (1, 0.95, 12.706204736432095),
    (1, 0.99, 63.65674116287399),
    (2, 0.90, 2.919985580355516),
    (2, 0.95, 4.302652729911275),
    (2, 0.99, 9.924843200914267),
    (4, 0.90, 2.131846786326649),
    (4, 0.95, 2.7764451051977987),
    (4, 0.99, 4.604094871415897),
    (9, 0.90, 1.8331129326536335),
    (9, 0.95, 2.2621571627409915),
    (9, 0.99, 3.2498355440153697),
    (10, 0.95, 2.2281388519649385),
    (29, 0.90, 1.6991270265334972),
    (29, 0.95, 2.045229642132703),
    (29, 0.99, 2.7563859036703344),
    (100, 0.95, 1.9839715184496334),
])
def test_t_critical_matches_reference_tables(df, conf, expected):
    val = stats_ci.t_critical(df, conf)
    assert val == pytest.approx(expected, rel=1e-9, abs=1e-9)


def test_t_distribution_exact_cauchy_and_inversion():
    # df=1 — распределение Коши: CDF(t) = 0.5 + arctan(t)/pi
    assert stats_ci.t_cdf(0.0, 1) == 0.5
    assert stats_ci.t_pvalue(0.0, 1) == 1.0
    assert stats_ci.t_cdf(1.0, 1) == pytest.approx(0.75, abs=1e-12)
    assert stats_ci.t_pvalue(1.0, 1) == pytest.approx(0.5, abs=1e-12)
    assert stats_ci.t_pvalue(math.sqrt(3.0), 1) == pytest.approx(1.0 / 3.0, abs=1e-12)

    # Симметрия и согласованность t_critical <-> t_pvalue
    for df in (1, 2, 5, 14, 29, 60):
        for conf in (0.80, 0.90, 0.95, 0.99):
            tc = stats_ci.t_critical(df, conf)
            assert stats_ci.t_pvalue(tc, df) == pytest.approx(1.0 - conf, abs=1e-10)
            assert stats_ci.t_pvalue(-tc, df) == pytest.approx(1.0 - conf, abs=1e-10)
            assert stats_ci.t_cdf(tc, df) == pytest.approx(0.5 + conf / 2.0, abs=1e-10)
            assert stats_ci.t_cdf(-tc, df) == pytest.approx(0.5 - conf / 2.0, abs=1e-10)

    # Бесконечности и валидация ошибок
    assert stats_ci.t_pvalue(float("inf"), 5) == 0.0
    assert stats_ci.t_pvalue(float("-inf"), 5) == 0.0
    assert stats_ci.t_cdf(float("inf"), 5) == 1.0
    assert stats_ci.t_cdf(float("-inf"), 5) == 0.0
    assert stats_ci.t_pvalue(1e200, 5) == 0.0

    with pytest.raises(ValueError):
        stats_ci.t_pvalue(1.0, 0)
    with pytest.raises(ValueError):
        stats_ci.t_pvalue(float("nan"), 5)
    with pytest.raises(ValueError):
        stats_ci.t_cdf(float("nan"), 5)
    with pytest.raises(ValueError):
        stats_ci.t_critical(0, 0.95)
    with pytest.raises(ValueError):
        stats_ci.t_critical(5, 1.0)
    with pytest.raises(ValueError):
        stats_ci.t_critical(5, 0.0)


# ---------- pearson_r ----------

def test_pearson_r_basic_and_edge_cases():
    assert stats_ci.pearson_r([1, 2, 3, 4], [2, 4, 6, 8]) == pytest.approx(1.0, abs=1e-6)
    assert stats_ci.pearson_r([1, 2, 3, 4], [10, 7, 4, 1]) == pytest.approx(-1.0, abs=1e-6)
    assert stats_ci.pearson_r([1, 0, -1, 0], [0, 1, 0, -1]) == pytest.approx(0.0, abs=1e-6)
    assert stats_ci.pearson_r([5, 5, 5], [1, 2, 3]) is None
    assert stats_ci.pearson_r([1], [1]) is None
    assert stats_ci.pearson_r([1, 2], [1, 2, 3]) is None
    assert stats_ci.pearson_r(None, [1, 2]) is None


# ---------- summarize_horizon ----------

HORIZON_KEYS = {
    "n", "mean", "median", "weighted_mean", "std", "se",
    "ci_low", "ci_high", "q_low", "q_high",
    "positive_share", "negative_share", "direction", "direction_agreement",
    "t_stat", "p_value", "excludes_zero", "significant",
}


def test_summarize_horizon_empty_and_non_finite():
    s = stats_ci.summarize_horizon([])
    assert set(s.keys()) == HORIZON_KEYS
    assert s["n"] == 0
    assert s["mean"] is None
    assert s["ci_low"] is None and s["ci_high"] is None
    assert s["direction"] == "flat"
    assert s["excludes_zero"] is False
    assert s["significant"] is False
    json.dumps(s, allow_nan=False)

    # None / NaN / Inf фильтруются
    s2 = stats_ci.summarize_horizon([None, float("nan"), float("inf"), float("-inf")])
    assert s2["n"] == 0
    assert s2["significant"] is False
    json.dumps(s2, allow_nan=False)


def test_summarize_horizon_n1_and_n2_boundaries():
    s1 = stats_ci.summarize_horizon([0.015], weights=[90.0], confidence=0.95)
    assert set(s1.keys()) == HORIZON_KEYS
    assert s1["n"] == 1
    assert s1["mean"] == pytest.approx(0.015)
    assert s1["median"] == pytest.approx(0.015)
    assert s1["weighted_mean"] == pytest.approx(0.015)
    assert s1["std"] is None and s1["se"] is None
    assert s1["ci_low"] is None and s1["ci_high"] is None
    assert s1["t_stat"] is None and s1["p_value"] is None
    assert s1["direction"] == "up"
    assert s1["positive_share"] == 1.0 and s1["negative_share"] == 0.0
    assert s1["direction_agreement"] == 1.0
    assert s1["excludes_zero"] is False
    assert s1["significant"] is False
    json.dumps(s1, allow_nan=False)

    # n=2: ДИ считается, но significant всегда False (порог n >= 3 по контракту)
    s2 = stats_ci.summarize_horizon([0.0200, 0.0202], confidence=0.95)
    assert s2["n"] == 2
    assert s2["ci_low"] > 0.0 and s2["ci_high"] > 0.0
    assert s2["excludes_zero"] is True
    assert s2["p_value"] < 0.05
    assert s2["significant"] is False
    json.dumps(s2, allow_nan=False)


def test_summarize_horizon_exact_math_positive_and_negative():
    vals = [0.012, 0.015, 0.018, 0.011, 0.014]
    weights = [95.0, 90.0, 85.0, 80.0, 70.0]
    s = stats_ci.summarize_horizon(vals, weights=weights, confidence=0.95)

    mean_exp = sum(vals) / len(vals)
    std_exp = statistics.stdev(vals)
    se_exp = std_exp / math.sqrt(len(vals))
    tc = stats_ci.t_critical(len(vals) - 1, 0.95)
    w_mean_exp = sum(v * w for v, w in zip(vals, weights)) / sum(weights)

    assert s["n"] == 5
    assert s["mean"] == pytest.approx(mean_exp, abs=1e-8)
    assert s["median"] == pytest.approx(0.014, abs=1e-8)
    assert s["weighted_mean"] == pytest.approx(w_mean_exp, abs=1e-8)
    assert s["std"] == pytest.approx(std_exp, abs=1e-8)
    assert s["se"] == pytest.approx(se_exp, abs=1e-8)
    assert s["ci_low"] == pytest.approx(mean_exp - tc * se_exp, abs=1e-8)
    assert s["ci_high"] == pytest.approx(mean_exp + tc * se_exp, abs=1e-8)
    assert s["t_stat"] == pytest.approx(mean_exp / se_exp, abs=1e-6)
    assert s["p_value"] == pytest.approx(stats_ci.t_pvalue(mean_exp / se_exp, 4), abs=1e-8)
    assert s["direction"] == "up"
    assert s["positive_share"] == 1.0 and s["negative_share"] == 0.0
    assert s["direction_agreement"] == 1.0
    assert s["excludes_zero"] is True
    assert s["significant"] is True
    json.dumps(s, allow_nan=False)

    # Отрицательный значимый сдвиг
    neg = stats_ci.summarize_horizon([-v for v in vals], confidence=0.95)
    assert neg["direction"] == "down"
    assert neg["ci_high"] < 0.0
    assert neg["negative_share"] == 1.0
    assert neg["direction_agreement"] == 1.0
    assert neg["excludes_zero"] is True
    assert neg["significant"] is True
    json.dumps(neg, allow_nan=False)


def test_summarize_horizon_crossing_zero_and_confidence_levels():
    noisy = [0.012, -0.010, 0.008, -0.009, 0.005, -0.004]
    s = stats_ci.summarize_horizon(noisy, confidence=0.95)
    assert s["ci_low"] < 0.0 < s["ci_high"]
    assert s["excludes_zero"] is False
    assert s["significant"] is False
    assert s["p_value"] > 0.05

    # Ширина ДИ растёт с уровнем доверия 90% < 95% < 99%
    s90 = stats_ci.summarize_horizon(noisy, confidence=0.90)
    s95 = stats_ci.summarize_horizon(noisy, confidence=0.95)
    s99 = stats_ci.summarize_horizon(noisy, confidence=0.99)
    w90 = s90["ci_high"] - s90["ci_low"]
    w95 = s95["ci_high"] - s95["ci_low"]
    w99 = s99["ci_high"] - s99["ci_low"]
    assert w90 < w95 < w99

    # Пограничная выборка: значима при 90% ДИ, но не при 99% ДИ
    borderline = [0.006, 0.001, 0.007, -0.001, 0.005]
    b90 = stats_ci.summarize_horizon(borderline, confidence=0.90)
    b99 = stats_ci.summarize_horizon(borderline, confidence=0.99)
    assert b90["significant"] is True
    assert b99["significant"] is False


def test_summarize_horizon_zero_std_and_zero_weights():
    # Одинаковые ненулевые значения при n=4 -> JSON-безопасно (t_stat=None, p=0.0, significant=True)
    same_pos = stats_ci.summarize_horizon([0.01, 0.01, 0.01, 0.01], weights=[0, 0, 0, 0], confidence=0.95)
    assert same_pos["std"] == 0.0
    assert same_pos["se"] == 0.0
    assert same_pos["ci_low"] == pytest.approx(0.01)
    assert same_pos["ci_high"] == pytest.approx(0.01)
    assert same_pos["weighted_mean"] == pytest.approx(0.01)
    assert same_pos["t_stat"] is None
    assert same_pos["p_value"] == 0.0
    assert same_pos["excludes_zero"] is True
    assert same_pos["significant"] is True
    json.dumps(same_pos, allow_nan=False)

    # Одинаковые ненулевые при n=2 -> excludes_zero=True, но significant=False
    same_two = stats_ci.summarize_horizon([0.01, 0.01], confidence=0.95)
    assert same_two["excludes_zero"] is True
    assert same_two["p_value"] == 0.0
    assert same_two["significant"] is False
    json.dumps(same_two, allow_nan=False)

    # Все нули -> flat, t=0, p=1, significant=False
    zeros = stats_ci.summarize_horizon([0.0, 0.0, 0.0, 0.0], confidence=0.95)
    assert zeros["direction"] == "flat"
    assert zeros["direction_agreement"] == 1.0
    assert zeros["t_stat"] == 0.0
    assert zeros["p_value"] == 1.0
    assert zeros["excludes_zero"] is False
    assert zeros["significant"] is False
    json.dumps(zeros, allow_nan=False)


# ---------- build_trajectory ----------

def _make_match(base_close, future_returns, window_len=20, score=90.0, pearson_r=0.95):
    candles = [{"close": base_close} for _ in range(window_len)]
    for ret in future_returns:
        candles.append({"close": base_close * (1.0 + ret)})
    return {"candles": candles, "score": score, "pearson_r": pearson_r}


def test_build_trajectory_empty_single_and_multi():
    assert stats_ci.build_trajectory([], 20) == []
    assert stats_ci.build_trajectory([_make_match(100.0, [0.01])], 0) == []

    # Единственный аналог: ci_low/ci_high == None
    m1 = _make_match(100.0, [0.001 * k for k in range(1, 11)])
    t1 = stats_ci.build_trajectory([m1], window_length=20, confidence=0.95, max_horizon=30)
    assert len(t1) == 10
    assert t1[0]["offset"] == 1 and t1[0]["n"] == 1
    assert t1[0]["ci_low"] is None and t1[0]["ci_high"] is None
    assert t1[9]["mean"] == pytest.approx(0.01, abs=1e-8)
    json.dumps(t1, allow_nan=False)

    # Несколько аналогов разной длины + совпадение с summarize_horizon
    m_a = _make_match(100.0, [0.001 * k for k in range(1, 31)])
    m_b = _make_match(200.0, [0.002 * k for k in range(1, 31)])
    m_c = _make_match(50.0, [0.0015 * k for k in range(1, 16)])  # обрывается после +15
    traj = stats_ci.build_trajectory([m_a, m_b, m_c], window_length=20, confidence=0.95, max_horizon=30)
    assert len(traj) == 30
    by_off = {p["offset"]: p for p in traj}
    assert by_off[5]["n"] == 3
    assert by_off[15]["n"] == 3
    assert by_off[16]["n"] == 2
    assert by_off[30]["n"] == 2

    h5 = stats_ci.summarize_horizon([0.005, 0.010, 0.0075], confidence=0.95)
    assert by_off[5]["mean"] == pytest.approx(h5["mean"], abs=1e-8)
    assert by_off[5]["median"] == pytest.approx(h5["median"], abs=1e-8)
    assert by_off[5]["ci_low"] == pytest.approx(h5["ci_low"], abs=1e-8)
    assert by_off[5]["ci_high"] == pytest.approx(h5["ci_high"], abs=1e-8)
    assert by_off[5]["min"] == pytest.approx(0.005, abs=1e-8)
    assert by_off[5]["max"] == pytest.approx(0.010, abs=1e-8)
    json.dumps(traj, allow_nan=False)


# ---------- build_verdict ----------

VERDICT_KEYS = {"status", "title", "explanation", "best_horizon", "avg_score", "avg_pearson_r"}


def test_build_verdict_reliable_weak_insufficient():
    matches_2 = [{"score": 92.0, "pearson_r": 0.91}, {"score": 88.0, "pearson_r": 0.85}]
    h_small = {
        "5": stats_ci.summarize_horizon([0.01, 0.011], confidence=0.95),
        "15": stats_ci.summarize_horizon([0.02, 0.021], confidence=0.95),
        "30": stats_ci.summarize_horizon([], confidence=0.95),
    }
    v_ins = stats_ci.build_verdict(h_small, matches_2, confidence=0.95)
    assert set(v_ins.keys()) == VERDICT_KEYS
    assert v_ins["status"] == "insufficient"
    assert v_ins["avg_score"] == pytest.approx(90.0)
    assert v_ins["avg_pearson_r"] == pytest.approx(0.88)
    json.dumps(v_ins, allow_nan=False)

    # Достаточно аналогов, но у всех нет продолжения
    matches_4 = [{"score": 80.0 + i, "pearson_r": 0.8 + i * 0.02} for i in range(4)]
    h_empty = {k: stats_ci.summarize_horizon([], confidence=0.95) for k in ("5", "15", "30")}
    v_no_fut = stats_ci.build_verdict(h_empty, matches_4, confidence=0.95)
    assert v_no_fut["status"] == "insufficient"
    assert v_no_fut["best_horizon"] is None

    # Reliable: значимый рост на +15 и +30
    h_rel = {
        "5": stats_ci.summarize_horizon([0.002, -0.001, 0.003, 0.000], confidence=0.95),
        "15": stats_ci.summarize_horizon([0.010, 0.012, 0.011, 0.013], confidence=0.95),
        "30": stats_ci.summarize_horizon([0.020, 0.021, 0.019, 0.022], confidence=0.95),
    }
    v_rel = stats_ci.build_verdict(h_rel, matches_4, confidence=0.95)
    assert v_rel["status"] == "reliable"
    assert v_rel["best_horizon"] in ("15", "30")
    assert "95%" in v_rel["title"]
    assert "роста" in v_rel["explanation"]
    json.dumps(v_rel, allow_nan=False)

    # Weak: разнонаправленные исходы на всех горизонтах
    h_weak = {
        "5": stats_ci.summarize_horizon([0.01, -0.01, 0.008, -0.009], confidence=0.95),
        "15": stats_ci.summarize_horizon([0.015, -0.014, 0.011, -0.012], confidence=0.95),
        "30": stats_ci.summarize_horizon([0.02, -0.02, 0.018, -0.017], confidence=0.95),
    }
    v_weak = stats_ci.build_verdict(h_weak, matches_4, confidence=0.95)
    assert v_weak["status"] == "weak"
    assert v_weak["best_horizon"] in ("5", "15", "30")
    assert "95%" in v_weak["title"]
    json.dumps(v_weak, allow_nan=False)
