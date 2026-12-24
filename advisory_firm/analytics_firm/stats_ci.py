"""Статистическая оценка достоверности паттернов (чистый stdlib Python, без numpy/scipy).

Реализует:
- регуляризованную неполную бета-функцию I_x(a, b) через модифицированный алгоритм Лентца;
- точное распределение Стьюдента: CDF, двусторонний p-value и критическое значение t_{1-α/2, df};
- корреляцию Пирсона;
- сводку по горизонтам с двусторонним t-интервалом Стьюдента и эмпирическими квантилями;
- поминутную траекторию накопленной доходности с доверительным коридором;
- итоговый вердикт статистической достоверности паттерна.
"""
import math
from statistics import median

MIN_CONFIDENCE = 0.80
MAX_CONFIDENCE = 0.99
DEFAULT_CONFIDENCE = 0.95

_EPS = 3e-14
_FPMIN = 1e-300
_MAXIT = 200
_ZERO_TOL = 1e-12
_STD_TOL = 1e-15


def normalize_confidence(confidence=DEFAULT_CONFIDENCE):
    """Нормализует уровень доверия (0.90/0.95/0.99 или 90/95/99) в диапазон [0.80, 0.99]."""
    if confidence in (None, ""):
        return DEFAULT_CONFIDENCE
    try:
        val = float(confidence)
    except (TypeError, ValueError) as e:
        raise ValueError("Уровень доверия должен быть числом (например, 0.90, 0.95, 0.99)") from e
    if math.isnan(val) or math.isinf(val):
        raise ValueError("Уровень доверия должен быть конечным числом")
    if val > 1.0:
        val = val / 100.0
    val = round(val, 4)
    if not MIN_CONFIDENCE <= val <= MAX_CONFIDENCE:
        raise ValueError(
            f"Уровень доверия должен быть от {MIN_CONFIDENCE:.2f} до {MAX_CONFIDENCE:.2f} "
            "(например, 0.90, 0.95, 0.99)"
        )
    return val


def _betacf(a, b, x):
    """Цепная дробь для неполной бета-функции (модифицированный метод Лентца)."""
    qab = a + b
    qap = a + 1.0
    qam = a - 1.0
    c = 1.0
    d = 1.0 - qab * x / qap
    if abs(d) < _FPMIN:
        d = _FPMIN
    d = 1.0 / d
    h = d
    for m in range(1, _MAXIT + 1):
        m2 = 2 * m
        # чётный шаг
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        if abs(d) < _FPMIN:
            d = _FPMIN
        c = 1.0 + aa / c
        if abs(c) < _FPMIN:
            c = _FPMIN
        d = 1.0 / d
        h *= d * c
        # нечётный шаг
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        if abs(d) < _FPMIN:
            d = _FPMIN
        c = 1.0 + aa / c
        if abs(c) < _FPMIN:
            c = _FPMIN
        d = 1.0 / d
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < _EPS:
            break
    return h


def regularized_incomplete_beta(a, b, x):
    """Регуляризованная неполная бета-функция I_x(a, b) для a > 0, b > 0, x in [0, 1]."""
    a, b, x = float(a), float(b), float(x)
    if a <= 0.0 or b <= 0.0:
        raise ValueError("Параметры a и b бета-функции должны быть положительными")
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    log_bt = (
        math.lgamma(a + b)
        - math.lgamma(a)
        - math.lgamma(b)
        + a * math.log(x)
        + b * math.log(1.0 - x)
    )
    bt = 0.0 if log_bt < -745.0 else math.exp(log_bt)
    if x < (a + 1.0) / (a + b + 2.0):
        res = bt * _betacf(a, b, x) / a
    else:
        res = 1.0 - bt * _betacf(b, a, 1.0 - x) / b
    return max(0.0, min(1.0, res))


def t_pvalue(t_stat, df):
    """Двусторонний p-value для t-статистики Стьюдента с df >= 1 степенями свободы."""
    df = float(df)
    if df < 1.0:
        raise ValueError("Число степеней свободы df должно быть >= 1")
    t_val = float(t_stat)
    if math.isnan(t_val):
        raise ValueError("t_stat не может быть NaN")
    if math.isinf(t_val):
        return 0.0
    if t_val == 0.0:
        return 1.0
    if abs(t_val) > 1e150:
        return 0.0
    x = df / (df + t_val * t_val)
    return regularized_incomplete_beta(0.5 * df, 0.5, x)


def t_cdf(t_stat, df):
    """Функция распределения (CDF) t-распределения Стьюдента P(T_df <= t_stat)."""
    df = float(df)
    if df < 1.0:
        raise ValueError("Число степеней свободы df должно быть >= 1")
    t_val = float(t_stat)
    if math.isnan(t_val):
        raise ValueError("t_stat не может быть NaN")
    if math.isinf(t_val):
        return 1.0 if t_val > 0 else 0.0
    if t_val == 0.0:
        return 0.5
    p_two = t_pvalue(t_val, df)
    return 1.0 - 0.5 * p_two if t_val > 0.0 else 0.5 * p_two


def t_critical(df, confidence=DEFAULT_CONFIDENCE):
    """Критическое значение t_{1-α/2, df} для двустороннего ДИ уровня confidence методом бисекции."""
    df = float(df)
    if df < 1.0:
        raise ValueError("Число степеней свободы df должно быть >= 1")
    conf = float(confidence)
    if not 0.0 < conf < 1.0:
        raise ValueError("Уровень доверия confidence должен быть в интервале (0, 1)")
    alpha = 1.0 - conf
    lo = 0.0
    hi = 2.0
    while t_pvalue(hi, df) > alpha:
        lo = hi
        hi *= 2.0
        if hi > 1e12:
            break
    for _ in range(96):
        mid = 0.5 * (lo + hi)
        if t_pvalue(mid, df) > alpha:
            lo = mid
        else:
            hi = mid
        if hi - lo <= 1e-12 * max(1.0, hi):
            break
    return 0.5 * (lo + hi)


def pearson_r(a, b):
    """Коэффициент корреляции Пирсона; возвращает None при коротком ряде или нулевой дисперсии."""
    if a is None or b is None or len(a) != len(b) or len(a) < 2:
        return None
    xs = [float(v) for v in a]
    ys = [float(v) for v in b]
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    if sxx <= 1e-30 or syy <= 1e-30:
        return None
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    r = sxy / math.sqrt(sxx * syy)
    r = max(-1.0, min(1.0, r))
    return round(r, 6)


def _quantile(sorted_vals, p):
    """Эмпирический квантиль с линейной интерполяцией (Type 7)."""
    n = len(sorted_vals)
    if n == 0:
        return None
    if n == 1:
        return sorted_vals[0]
    pos = p * (n - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return sorted_vals[lo]
    frac = pos - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def summarize_horizon(values, weights=None, confidence=DEFAULT_CONFIDENCE):
    """Полная статистика и двусторонний t-ДИ для доходностей на заданном горизонте."""
    conf = normalize_confidence(confidence)
    alpha = 1.0 - conf

    clean_vals = []
    clean_weights = []
    if weights is None:
        for v in values or ():
            if v is not None and math.isfinite(float(v)):
                clean_vals.append(float(v))
                clean_weights.append(1.0)
    else:
        for v, w in zip(values or (), weights):
            if v is not None and math.isfinite(float(v)):
                clean_vals.append(float(v))
                wf = float(w) if w is not None and math.isfinite(float(w)) and float(w) > 0 else 0.0
                clean_weights.append(wf)

    n = len(clean_vals)
    if n == 0:
        return {
            "n": 0,
            "mean": None,
            "median": None,
            "weighted_mean": None,
            "std": None,
            "se": None,
            "ci_low": None,
            "ci_high": None,
            "q_low": None,
            "q_high": None,
            "positive_share": None,
            "negative_share": None,
            "direction": "flat",
            "direction_agreement": None,
            "t_stat": None,
            "p_value": None,
            "excludes_zero": False,
            "significant": False,
        }

    mean_v = sum(clean_vals) / n
    med_v = float(median(clean_vals))
    w_sum = sum(clean_weights)
    w_mean = (
        sum(v * w for v, w in zip(clean_vals, clean_weights)) / w_sum
        if w_sum > 0.0
        else mean_v
    )

    sorted_vals = sorted(clean_vals)
    q_low = _quantile(sorted_vals, alpha / 2.0)
    q_high = _quantile(sorted_vals, 1.0 - alpha / 2.0)

    pos_count = sum(1 for v in clean_vals if v > 0.0)
    neg_count = sum(1 for v in clean_vals if v < 0.0)
    pos_share = pos_count / n
    neg_share = neg_count / n

    if mean_v > _ZERO_TOL:
        direction = "up"
        agreement = pos_share
    elif mean_v < -_ZERO_TOL:
        direction = "down"
        agreement = neg_share
    else:
        direction = "flat"
        if pos_count == 0 and neg_count == 0:
            agreement = 1.0
        else:
            agreement = max(pos_share, neg_share)

    if n < 2:
        return {
            "n": n,
            "mean": round(mean_v, 8),
            "median": round(med_v, 8),
            "weighted_mean": round(w_mean, 8),
            "std": None,
            "se": None,
            "ci_low": None,
            "ci_high": None,
            "q_low": round(q_low, 8),
            "q_high": round(q_high, 8),
            "positive_share": round(pos_share, 4),
            "negative_share": round(neg_share, 4),
            "direction": direction,
            "direction_agreement": round(agreement, 4),
            "t_stat": None,
            "p_value": None,
            "excludes_zero": False,
            "significant": False,
        }

    variance = sum((v - mean_v) ** 2 for v in clean_vals) / (n - 1)
    std_v = math.sqrt(max(0.0, variance))
    se_v = std_v / math.sqrt(n)

    if se_v <= _STD_TOL:
        ci_lo = mean_v
        ci_hi = mean_v
        if abs(mean_v) <= _ZERO_TOL:
            t_stat = 0.0
            p_val = 1.0
            excludes_zero = False
        else:
            # Все значения одинаковы и отличны от нуля: t -> ±inf (JSON-безопасно возвращаем None), p = 0.0
            t_stat = None
            p_val = 0.0
            excludes_zero = True
    else:
        t_crit = t_critical(n - 1, conf)
        half = t_crit * se_v
        ci_lo = mean_v - half
        ci_hi = mean_v + half
        t_stat = mean_v / se_v
        p_val = t_pvalue(t_stat, n - 1)
        excludes_zero = (ci_lo > 0.0) or (ci_hi < 0.0)

    significant = (n >= 3) and excludes_zero and (p_val is not None) and (p_val < alpha)

    return {
        "n": n,
        "mean": round(mean_v, 8),
        "median": round(med_v, 8),
        "weighted_mean": round(w_mean, 8),
        "std": round(std_v, 8),
        "se": round(se_v, 8),
        "ci_low": round(ci_lo, 8),
        "ci_high": round(ci_hi, 8),
        "q_low": round(q_low, 8),
        "q_high": round(q_high, 8),
        "positive_share": round(pos_share, 4),
        "negative_share": round(neg_share, 4),
        "direction": direction,
        "direction_agreement": round(agreement, 4),
        "t_stat": round(t_stat, 6) if t_stat is not None else None,
        "p_value": round(p_val, 8) if p_val is not None else None,
        "excludes_zero": bool(excludes_zero),
        "significant": bool(significant),
    }


def build_trajectory(matches, window_length, confidence=DEFAULT_CONFIDENCE, max_horizon=30):
    """Поминутная траектория накопленной доходности (от close последней свечи окна) с ДИ."""
    conf = normalize_confidence(confidence)
    window_length = int(window_length)
    max_horizon = int(max_horizon)
    if window_length < 1 or max_horizon < 1 or not matches:
        return []

    t_cache = {}
    trajectory = []
    for offset in range(1, max_horizon + 1):
        vals = []
        idx = window_length - 1 + offset
        for m in matches:
            candles = m.get("candles") or ()
            if len(candles) <= idx:
                continue
            base_close = float(candles[window_length - 1]["close"])
            if base_close <= 0.0:
                continue
            ret = float(candles[idx]["close"]) / base_close - 1.0
            vals.append(ret)
        n = len(vals)
        if n == 0:
            continue
        mean_v = sum(vals) / n
        med_v = float(median(vals))
        min_v = min(vals)
        max_v = max(vals)
        if n >= 2:
            variance = sum((v - mean_v) ** 2 for v in vals) / (n - 1)
            se_v = math.sqrt(max(0.0, variance)) / math.sqrt(n)
            if se_v <= _STD_TOL:
                ci_lo = mean_v
                ci_hi = mean_v
            else:
                df = n - 1
                if df not in t_cache:
                    t_cache[df] = t_critical(df, conf)
                half = t_cache[df] * se_v
                ci_lo = mean_v - half
                ci_hi = mean_v + half
            ci_lo_r = round(ci_lo, 8)
            ci_hi_r = round(ci_hi, 8)
        else:
            ci_lo_r = None
            ci_hi_r = None
        trajectory.append({
            "offset": offset,
            "n": n,
            "mean": round(mean_v, 8),
            "median": round(med_v, 8),
            "ci_low": ci_lo_r,
            "ci_high": ci_hi_r,
            "min": round(min_v, 8),
            "max": round(max_v, 8),
        })
    return trajectory


def _pick_best_horizon(items):
    """Выбирает наиболее показательный горизонт (наименьший p-value, затем большее |mean| и n)."""
    order_pref = {"15": 0, "30": 1, "5": 2}

    def sort_key(pair):
        h, s = pair
        p = s["p_value"] if s["p_value"] is not None else 2.0
        mag = abs(s["mean"]) if s["mean"] is not None else 0.0
        return (p, -mag, -s["n"], order_pref.get(h, 9))

    return min(items, key=sort_key)[0]


def build_verdict(horizons, matches, confidence=DEFAULT_CONFIDENCE):
    """Формирует человекочитаемый вердикт статистической достоверности паттерна."""
    conf = normalize_confidence(confidence)
    conf_pct = int(round(conf * 100))

    scores = [float(m["score"]) for m in (matches or ()) if m.get("score") is not None]
    avg_score = round(sum(scores) / len(scores), 2) if scores else None

    rs = [float(m["pearson_r"]) for m in (matches or ()) if m.get("pearson_r") is not None]
    avg_pearson_r = round(sum(rs) / len(rs), 4) if rs else None

    horizon_items = list((horizons or {}).items())
    valid_h = [(h, s) for h, s in horizon_items if s.get("n", 0) >= 3]
    sig_h = [(h, s) for h, s in valid_h if s.get("significant")]

    if not valid_h or len(matches or ()) < 3:
        any_h = [(h, s) for h, s in horizon_items if s.get("n", 0) > 0]
        best_h = max(any_h, key=lambda pair: pair[1]["n"])[0] if any_h else None
        return {
            "status": "insufficient",
            "title": "Недостаточно данных для статистического вывода",
            "explanation": (
                f"Найдено аналогов: {len(matches or ())}. Для проверки значимости с {conf_pct}% "
                "доверительным интервалом Стьюдента требуется минимум 3 аналога с известным "
                "продолжением. Увеличьте лимит, выберите более позднюю сессию или режим «Весь рынок»."
            ),
            "best_horizon": best_h,
            "avg_score": avg_score,
            "avg_pearson_r": avg_pearson_r,
        }

    if sig_h:
        best_h = _pick_best_horizon(sig_h)
        hs = horizons[best_h]
        dir_word = "роста" if hs["direction"] == "up" else (
            "снижения" if hs["direction"] == "down" else "отклонения от нуля"
        )
        ordered_sig = sorted(
            (h for h, _ in sig_h),
            key=lambda k: (int(k) if str(k).isdigit() else 999, str(k)),
        )
        sig_list = ", ".join(f"+{h} мин" for h in ordered_sig)
        p_str = f"{hs['p_value']:.4f}" if hs["p_value"] is not None else "—"
        agr_str = f"{hs['direction_agreement'] * 100:.0f}%" if hs["direction_agreement"] is not None else "—"
        return {
            "status": "reliable",
            "title": f"Паттерн статистически значим ({conf_pct}% ДИ не пересекает 0)",
            "explanation": (
                f"На горизонте +{best_h} мин (n={hs['n']}) {conf_pct}% доверительный интервал "
                f"[{hs['ci_low'] * 100:+.2f}%; {hs['ci_high'] * 100:+.2f}%] целиком лежит в области "
                f"{dir_word} (среднее {hs['mean'] * 100:+.2f}%, p={p_str}, совпадение направления {agr_str}). "
                f"Значимые горизонты: {sig_list}."
            ),
            "best_horizon": best_h,
            "avg_score": avg_score,
            "avg_pearson_r": avg_pearson_r,
        }

    best_h = _pick_best_horizon(valid_h)
    hs = horizons[best_h]
    p_str = f"{hs['p_value']:.4f}" if hs["p_value"] is not None else "—"
    if hs.get("ci_low") is not None and hs.get("ci_high") is not None:
        ci_text = f"[{hs['ci_low'] * 100:+.2f}%; {hs['ci_high'] * 100:+.2f}%]"
        mean_text = f"{hs['mean'] * 100:+.2f}%"
    else:
        ci_text = "не определён"
        mean_text = "—"
    return {
        "status": "weak",
        "title": f"Паттерн статистически не подтверждён ({conf_pct}% ДИ пересекает 0)",
        "explanation": (
            f"На всех горизонтах {conf_pct}% доверительный интервал включает 0% "
            f"(лучший горизонт +{best_h} мин, n={hs['n']}: ДИ {ci_text}, среднее {mean_text}, p={p_str}). "
            "Продолжения после найденных аналогов разнонаправлены — устойчивый статистический сдвиг не выявлен."
        ),
        "best_horizon": best_h,
        "avg_score": avg_score,
        "avg_pearson_r": avg_pearson_r,
    }
