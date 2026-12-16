"""
Train the trade autoencoder on clean simulated order flow.

  python ml_service/train.py [--symbols 32 --ticks 4000 --seed 7]

Pipeline: market_sim (no anomalies) -> FeatureExtractor -> time-ordered
train/val split -> RobustScaler fitted on train only -> Adam with early
stopping on val MSE -> ml_service/artifacts/{model.pt,scaler.json,metadata.json}
"""
import argparse
import datetime as dt
import os
import random
import sys
import time

import numpy as np
import torch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from artifacts import DEFAULT_DIR, save_artifacts  # noqa: E402
from autoencoder import TradeAutoencoder  # noqa: E402
from dataset import clean_dataset  # noqa: E402
from features import N_FEATURES  # noqa: E402
from scaler import RobustScaler  # noqa: E402


def set_seeds(seed):
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)


def train_autoencoder(X_train, X_val, epochs=200, patience=10, lr=1e-3, batch_size=256, seed=0):
    """Returns (best model, history). X_* are already scaled float32 arrays."""
    set_seeds(seed)
    model = TradeAutoencoder(X_train.shape[1])
    opt = torch.optim.Adam(model.parameters(), lr=lr)
    xt, xv = torch.from_numpy(X_train), torch.from_numpy(X_val)
    gen = torch.Generator().manual_seed(seed)

    best_val, best_state, bad_epochs, history = float("inf"), None, 0, []
    for epoch in range(epochs):
        model.train()
        perm = torch.randperm(len(xt), generator=gen)
        total = 0.0
        for i in range(0, len(xt), batch_size):
            batch = xt[perm[i:i + batch_size]]
            opt.zero_grad()
            loss = model.reconstruction_error(batch).mean()
            loss.backward()
            opt.step()
            total += loss.item() * len(batch)
        model.eval()
        with torch.no_grad():
            val = model.reconstruction_error(xv).mean().item()
        history.append({"epoch": epoch, "train": total / len(xt), "val": val})
        if val < best_val - 1e-6:
            best_val, bad_epochs = val, 0
            best_state = {k: v.clone() for k, v in model.state_dict().items()}
        else:
            bad_epochs += 1
            if bad_epochs >= patience:
                break
    model.load_state_dict(best_state)
    model.eval()
    return model, history


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--symbols", type=int, default=32)
    ap.add_argument("--ticks", type=int, default=4000)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--val-frac", type=float, default=0.15)
    ap.add_argument("--epochs", type=int, default=200)
    ap.add_argument("--patience", type=int, default=10)
    ap.add_argument("--lr", type=float, default=1e-3)
    ap.add_argument("--batch-size", type=int, default=256)
    ap.add_argument("--out", default=DEFAULT_DIR)
    args = ap.parse_args(argv)

    t0 = time.time()
    set_seeds(args.seed)
    trades, X = clean_dataset(args.symbols, args.ticks, args.seed)
    assert X.shape[1] == N_FEATURES
    print(f"generated {len(X)} clean trades from {args.symbols} symbols x {args.ticks} ticks "
          f"in {time.time() - t0:.1f}s")

    # Time-ordered split: validate on the *later* part of the stream so the
    # val set isn't just interleaved neighbours of training rows.
    n_val = int(len(X) * args.val_frac)
    X_tr_raw, X_val_raw = X[:-n_val], X[-n_val:]
    scaler = RobustScaler().fit(X_tr_raw)
    X_tr, X_val = scaler.transform(X_tr_raw), scaler.transform(X_val_raw)

    model, history = train_autoencoder(X_tr, X_val, args.epochs, args.patience, args.lr,
                                       args.batch_size, args.seed)
    best = min(history, key=lambda h: h["val"])
    print(f"trained {len(history)} epochs; best val MSE {best['val']:.4f} at epoch {best['epoch']}")

    with torch.no_grad():
        val_mse = model.reconstruction_error(torch.from_numpy(X_val)).numpy()
    pct = {f"p{p}": float(np.percentile(val_mse, p)) for p in (50, 90, 99, 99.9)}

    save_artifacts(model, scaler, {
        "trained_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "train_config": vars(args) | {"out": None},
        "n_train": len(X_tr), "n_val": len(X_val),
        "epochs_run": len(history), "best_epoch": best["epoch"],
        "best_val_mse": best["val"],
        "val_mse_percentiles": pct,
    }, args.out)
    print(f"val MSE percentiles {pct}")
    print(f"saved artifacts to {args.out} ({time.time() - t0:.1f}s total)")


if __name__ == "__main__":
    main()
