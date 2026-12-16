"""
Evaluate anomaly detectors on labeled simulated trade streams.

  python ml_service/evaluate.py [--seeds 101 102 103 --symbols 12 --ticks 3000]

Builds labeled test sets with injected fat-finger, off-market, flash-crash,
spoofing and wash-trading anomalies (data_gen/market_sim.py, seeds disjoint
from training), then
reports per-trade precision / recall / F1 at each method's operating point,
threshold-free PR-AUC (average precision), per-type recall, and per-event
recall. Writes docs/evaluation.md, docs/evaluation.json, docs/pr_curves.png.

Methods
  autoencoder+EMA      trained AE, MSE score, online per-symbol EMAThreshold
  autoencoder p99      trained AE, static cutoff = p99 of validation MSE
  random AE+EMA        untrained weights + identity scaling (what the service
                       ran before this change), same EMAThreshold
  scaled L2 distance   mean squared robust-scaled feature value, i.e. distance
                       from the training median; no learning beyond the scaler.
                       Shows how much the autoencoder adds over the scaler.
  rolling z-score      max(|z| of price, |z| of log qty) vs previous 60
                       trades of the symbol, flag at 3
  IsolationForest      sklearn, on the same scaled features, fitted on the
                       clean training data, cutoff = p99 of training scores
"""
import argparse
import json
import math
import os
import platform
import sys
import time
from collections import defaultdict, deque

import numpy as np
import torch
from sklearn.ensemble import IsolationForest
from sklearn.metrics import average_precision_score, precision_recall_curve

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from artifacts import DEFAULT_DIR, Scorer, load_artifacts  # noqa: E402
from autoencoder import EMAThreshold, TradeAutoencoder  # noqa: E402
from dataset import TICK_RANGE_S, clean_dataset, labeled_dataset, market_sim  # noqa: E402
from features import N_FEATURES  # noqa: E402
from scaler import RobustScaler  # noqa: E402

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOCS = os.path.join(REPO, "docs")

# categorical slots 1-6 of the validated reference palette (light mode)
COLORS = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17"]


def ema_flags(trades, scores, fallback=None, **ema_kwargs):
    """Run per-symbol EMAThreshold over scores in stream order."""
    th = {}
    flags = np.zeros(len(scores), dtype=bool)
    for i, (t, s) in enumerate(zip(trades, scores)):
        ema = th.get(t["symbol"])
        if ema is None:
            ema = th[t["symbol"]] = EMAThreshold(fallback_threshold=fallback, **ema_kwargs)
        flags[i], _ = ema.update_and_check(float(s), t["timestamp"])
    return flags


def rolling_zscore(trades, window=60, warmup=30):
    """Classic baseline: how many sigmas is this trade's price / log size
    from the symbol's previous `window` trades."""
    px, lq = defaultdict(lambda: deque(maxlen=window)), defaultdict(lambda: deque(maxlen=window))
    scores = np.zeros(len(trades))
    valid = np.zeros(len(trades), dtype=bool)
    for i, t in enumerate(trades):
        p, q = float(t["price"]), math.log(max(int(t["quantity"]), 1))
        hp, hq = px[t["symbol"]], lq[t["symbol"]]
        if len(hp) >= 2:
            a, b = np.fromiter(hp, float), np.fromiter(hq, float)
            zp = abs(p - a.mean()) / (a.std() + 1e-4 * p)
            zq = abs(q - b.mean()) / (b.std() + 0.05)
            scores[i] = max(zp, zq)
            valid[i] = len(hp) >= warmup
        hp.append(p)
        hq.append(q)
    return scores, valid & (scores > 3.0)


def metrics(y, flags, scores):
    tp = int((flags & (y == 1)).sum())
    fp = int((flags & (y == 0)).sum())
    fn = int((~flags & (y == 1)).sum())
    prec = tp / (tp + fp) if tp + fp else 0.0
    rec = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
    return {"precision": prec, "recall": rec, "f1": f1,
            "pr_auc": float(average_precision_score(y, scores)),
            "flag_rate": float(flags.mean())}


def per_type(trades, flags):
    out = {}
    types = np.array([t["anomaly_type"] or "" for t in trades])
    events = np.array([t["event"] or 0 for t in trades])
    for k in market_sim.ANOMALY_TYPES:
        m = types == k
        if not m.any():
            continue
        ev = np.unique(events[m])
        hit = sum(flags[m & (events == e)].any() for e in ev)
        out[k] = {"trade_recall": float(flags[m].mean()), "n_trades": int(m.sum()),
                  "event_recall": hit / len(ev), "n_events": int(len(ev))}
    return out


def run_methods(trades, X, scorer, random_scorer, iforest, if_cut, p99_cut, l2_cut):
    """Returns {method: (scores, flags)} for one labeled stream."""
    ae = scorer.mse_batch(X)
    rnd = random_scorer.mse_batch(X)
    z_scores, z_flags = rolling_zscore(trades)
    Z = scorer.scaler.transform(X)
    if_scores = -iforest.score_samples(Z)
    l2 = (Z.astype(np.float64) ** 2).mean(axis=1)
    return {
        "autoencoder+EMA": (ae, ema_flags(trades, ae, fallback=p99_cut)),
        "autoencoder p99": (ae, ae > p99_cut),
        "random AE+EMA": (rnd, ema_flags(trades, rnd)),
        "rolling z-score": (z_scores, z_flags),
        "IsolationForest": (if_scores, if_scores > if_cut),
        "scaled L2 distance": (l2, l2 > l2_cut),
    }


def fmt(vals):
    return f"{np.mean(vals):.3f} ± {np.std(vals):.3f}" if len(vals) > 1 else f"{vals[0]:.3f}"


# methods that share a score share a PR curve; operating points differ
CURVE_OF = {"autoencoder+EMA": "trained autoencoder", "autoencoder p99": "trained autoencoder",
            "random AE+EMA": "random-weights AE", "rolling z-score": "rolling z-score",
            "IsolationForest": "IsolationForest", "scaled L2 distance": "scaled L2 distance"}


def plot_pr(curves, points, prevalence, path):
    """curves: {curve name: (recall, precision, ap)};
    points: {method: (recall, precision)} operating points."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(7.5, 5), dpi=150)
    color_of = dict(zip(curves, COLORS))
    for name, (rec, prec, ap) in curves.items():
        ax.plot(rec, prec, color=color_of[name], lw=2, label=f"{name}  (AP {ap:.3f})", zorder=2)
    for method, (r, p) in points.items():
        ax.scatter([r], [p], s=64, color=color_of[CURVE_OF[method]], edgecolor="white",
                   linewidth=2, zorder=3)
        if method.startswith("autoencoder"):
            ax.annotate(method.replace("autoencoder ", "AE ").replace("autoencoder+", "AE+"),
                        (r, p), xytext=(-8, -16), textcoords="offset points",
                        ha="right", fontsize=8, color="#191919")
    ax.axhline(prevalence, color="#999999", lw=1, ls="--", zorder=1)
    ax.text(0.25, prevalence + 0.015, f"chance (prevalence {prevalence:.3f})",
            ha="left", va="bottom", fontsize=8, color="#666666")
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1.02)
    ax.set_xlabel("Recall", color="#191919")
    ax.set_ylabel("Precision", color="#191919")
    ax.set_title("Precision-recall per trade, pooled over test seeds (dots = operating points)",
                 fontsize=10, color="#191919", loc="left")
    ax.grid(color="#e6e6e6", lw=0.8)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color("#bbbbbb")
    ax.tick_params(colors="#666666")
    ax.legend(frameon=False, fontsize=9, loc="lower left", bbox_to_anchor=(0.08, 0.2))
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--seeds", type=int, nargs="+", default=[101, 102, 103])
    ap.add_argument("--symbols", type=int, default=12)
    ap.add_argument("--ticks", type=int, default=3000)
    ap.add_argument("--anomaly-prob", type=float, default=0.01,
                    help="per symbol per tick probability of starting an anomaly")
    ap.add_argument("--artifacts", default=DEFAULT_DIR)
    ap.add_argument("--docs", default=DOCS)
    args = ap.parse_args(argv)
    t0 = time.time()

    model, scaler, meta = load_artifacts(args.artifacts)
    scorer = Scorer(model, scaler)
    torch.manual_seed(0)
    random_scorer = Scorer(TradeAutoencoder(N_FEATURES), RobustScaler.identity(N_FEATURES), trained=False)
    p99_cut = meta["val_mse_percentiles"]["p99"]

    # IsolationForest gets the same clean training stream the AE was trained on.
    cfg = meta["train_config"]
    tr_clean, X_clean = clean_dataset(cfg["symbols"], cfg["ticks"], cfg["seed"])
    X_clean = X_clean[np.array([t["symbol"] not in set(meta["val_symbols"]) for t in tr_clean])]
    iforest = IsolationForest(n_estimators=200, random_state=0).fit(scaler.transform(X_clean))
    if_cut = float(np.percentile(-iforest.score_samples(scaler.transform(X_clean[::4])), 99))
    l2_cut = float(np.percentile((scaler.transform(X_clean).astype(np.float64) ** 2).mean(axis=1), 99))

    ablation = {"no adaptation (pre-Phase-2 behaviour)": dict(adapt_after=10**9),
                "adapt after 50 flags, count only": dict(adapt_min_seconds=0),
                "adapt after 50 flags lasting >= 10s (default)": dict()}
    abl = defaultdict(list)
    per_seed = defaultdict(list)
    types_seed = defaultdict(list)
    pooled = defaultdict(lambda: ([], []))
    ys, n_trades, n_pos = [], 0, 0
    for seed in args.seeds:
        trades, X = labeled_dataset(args.symbols, args.ticks, seed, args.anomaly_prob)
        y = np.array([t["label"] for t in trades])
        ys.append(y)
        n_trades += len(y)
        n_pos += int(y.sum())
        for name, (scores, flags) in run_methods(trades, X, scorer, random_scorer,
                                                 iforest, if_cut, p99_cut, l2_cut).items():
            per_seed[name].append(metrics(y, flags, scores))
            types_seed[name].append(per_type(trades, flags))
            pooled[name][0].append(scores)
            pooled[name][1].append(flags)
        ae_scores = scorer.mse_batch(X)
        for name, kw in ablation.items():
            abl[name].append(metrics(y, ema_flags(trades, ae_scores, fallback=p99_cut, **kw), ae_scores))
        print(f"seed {seed}: {len(y)} trades, {y.sum()} anomalous ({y.mean():.1%})")

    y_all = np.concatenate(ys)
    curves, points = {}, {}
    for name, (s, f) in pooled.items():
        s, f = np.concatenate(s), np.concatenate(f)
        if CURVE_OF[name] not in curves:
            prec, rec, _ = precision_recall_curve(y_all, s)
            curves[CURVE_OF[name]] = (rec, prec, average_precision_score(y_all, s))
        tp = (f & (y_all == 1)).sum()
        points[name] = (tp / max(y_all.sum(), 1), tp / max(f.sum(), 1))

    os.makedirs(args.docs, exist_ok=True)
    plot_pr(curves, points, y_all.mean(), os.path.join(args.docs, "pr_curves.png"))

    summary = {name: {k: [m[k] for m in ms] for k in ms[0]} for name, ms in per_seed.items()}
    type_summary = {}
    for name, runs in types_seed.items():
        type_summary[name] = {}
        for k in market_sim.ANOMALY_TYPES:
            rs = [r[k] for r in runs if k in r]
            if rs:
                type_summary[name][k] = {f: [r[f] for r in rs] for f in rs[0]}

    env = f"{platform.platform()}, Python {platform.python_version()}, torch {torch.__version__}"
    with open(os.path.join(args.docs, "evaluation.json"), "w") as f:
        json.dump({"args": vars(args) | {"artifacts": None, "docs": None}, "env": env,
                   "n_trades": n_trades, "n_anomalous": n_pos,
                   "metrics": summary, "per_type": type_summary}, f, indent=2)

    cmd = "python ml_service/train.py && python ml_service/evaluate.py"
    lines = [
        "# Detector evaluation",
        "",
        "_Generated by `ml_service/evaluate.py`; do not edit by hand._",
        "",
        f"- Command: `{cmd}` (defaults: train seed {cfg['seed']}, {cfg['symbols']} symbols x "
        f"{cfg['ticks']} ticks; test seeds {args.seeds}, {args.symbols} symbols x {args.ticks} ticks, "
        f"anomaly prob {args.anomaly_prob}/symbol/tick, per-symbol tick interval log-uniform in "
        f"{TICK_RANGE_S[0]}-{TICK_RANGE_S[1]}s)",
        f"- Environment: {env}",
        f"- Model trained at {meta['trained_at']}: {meta['n_train']} train / {meta['n_val']} val trades, "
        f"best val MSE {meta['best_val_mse']:.4f} (epoch {meta['best_epoch']})",
        f"- Test set: {n_trades} trades, {n_pos} labeled anomalous ({n_pos / n_trades:.1%}), "
        f"{len(args.seeds)} independent seeds. Values are mean ± std across seeds.",
        "",
        "## Per-trade metrics",
        "",
        "Precision/recall/F1 are at each method's own operating point; PR-AUC "
        "(average precision) is threshold-free. Chance-level PR-AUC equals the "
        f"anomaly prevalence ({n_pos / n_trades:.3f}).",
        "",
        "| Method | Precision | Recall | F1 | PR-AUC | Flag rate |",
        "|---|---|---|---|---|---|",
    ]
    for name, s in summary.items():
        lines.append(f"| {name} | {fmt(s['precision'])} | {fmt(s['recall'])} | {fmt(s['f1'])} | "
                     f"{fmt(s['pr_auc'])} | {fmt(s['flag_rate'])} |")
    pa = {k: float(np.mean(v["pr_auc"])) for k, v in summary.items()}
    lines += ["", "Computed comparisons (mean PR-AUC difference):", "",
              f"- trained AE vs random-weights unscaled AE (the previous service setup, but on the new features): {pa['autoencoder+EMA'] - pa['random AE+EMA']:+.3f}",
              f"- trained AE vs IsolationForest: {pa['autoencoder+EMA'] - pa['IsolationForest']:+.3f}",
              f"- trained AE vs scaled L2 distance (scaler only, no model): "
              f"{pa['autoencoder+EMA'] - pa['scaled L2 distance']:+.3f}. A small gap here means most of "
              "the detection power comes from the feature design + robust scaling, not from the "
              "autoencoder itself.",
              f"- best operating point by F1: "
              f"{max(summary, key=lambda k: np.mean(summary[k]['f1']))}"]
    lines += ["", "![PR curves](pr_curves.png)", "",
              "## Recall by anomaly type", "",
              "Trade recall = share of that type's labeled trades flagged. Event recall = share of "
              "injected anomalies (one order, or one flash-crash episode) with at least one flagged trade.",
              "",
              "| Method | " + " | ".join(f"{k} trade / event" for k in market_sim.ANOMALY_TYPES) + " |",
              "|---|" + "---|" * len(market_sim.ANOMALY_TYPES)]
    for name, ts in type_summary.items():
        cells = [f"{np.mean(ts[k]['trade_recall']):.3f} / {np.mean(ts[k]['event_recall']):.3f}"
                 if k in ts else "n/a" for k in market_sim.ANOMALY_TYPES]
        lines.append(f"| {name} | " + " | ".join(cells) + " |")
    lines += ["## EMA threshold ablation (trained autoencoder scores)", "",
              "Same test streams. The regime-shift adaptation must not let one order sweeping the "
              "book (hundreds of anomalous fills in the same millisecond) count as a regime change.", "",
              "| EMA variant | Precision | Recall | F1 | Flag rate |", "|---|---|---|---|---|"]
    for name, ms in abl.items():
        lines.append(f"| {name} | " + " | ".join(fmt([m[k] for m in ms]) for k in
                                                ("precision", "recall", "f1", "flag_rate")) + " |")
    lines.append("")
    any_types = next(iter(type_summary.values()))
    lines += ["", "Labeled counts (summed over seeds): " + ", ".join(
        f"{k}: {sum(v['n_trades'])} trades / {sum(v['n_events'])} events" for k, v in any_types.items()), ""]
    lines += [
        "## How labels are defined, and caveats",
        "",
        "- A trade is anomalous if its incoming or its resting order was injected. "
        "This means some labeled trades are indistinguishable from normal ones at the trade level by "
        "construction: for example, the first fill of an off-market buy executes at the *resting* "
        "ask's normal price. Per-trade recall therefore has a ceiling below 1; event recall is "
        "the more operational number.",
        "- All data is synthetic (Merton jump-diffusion + a fixed maker/taker pattern). Numbers say how "
        "well each method separates *these* injected anomalies from *this* simulator's normal flow; "
        "they are not evidence about real market data.",
        "- Features only see executed trades, so a large order that never trades is invisible here.",
        "",
    ]
    with open(os.path.join(args.docs, "evaluation.md"), "w") as f:
        f.write("\n".join(lines))
    print("\n".join(lines[lines.index("| Method | Precision | Recall | F1 | PR-AUC | Flag rate |"):]))
    print(f"\nwrote {args.docs}/evaluation.md, evaluation.json, pr_curves.png ({time.time() - t0:.0f}s)")


if __name__ == "__main__":
    main()
