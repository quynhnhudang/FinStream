"""
Score the LIVE pipeline against the generator's ground truth.

  python scripts/live_eval.py labels.jsonl trades.jsonl

labels.jsonl  -- written by data_gen/generator.py when LABELS_FILE is set
trades.jsonl  -- trade messages as broadcast by ml_service (scripts/ws_probe.py dump)

A trade counts as anomalous if its resting or incoming order was injected
(same definition as ml_service/evaluate.py). Prints per-trade precision /
recall and per-type event recall as JSON.
"""
import json
import sys
from collections import defaultdict


def main(labels_path, trades_path):
    labels = {}
    for line in open(labels_path):
        if line.strip():
            d = json.loads(line)
            labels[d["id"]] = (d["anomaly"], d["event"])
    trades = [json.loads(l) for l in open(trades_path) if l.strip()]
    tp = fp = fn = 0
    events = defaultdict(lambda: [False])          # (type, event) -> [detected]
    for t in trades:
        lab = labels.get(t.get("incoming_order_id")) or labels.get(t.get("resting_order_id"))
        flagged = bool(t.get("is_anomaly"))
        if lab:
            events[lab][0] |= flagged
            tp += flagged
            fn += not flagged
        else:
            fp += flagged
    by_type = defaultdict(lambda: [0, 0])
    for (kind, _), (hit,) in events.items():
        by_type[kind][0] += hit
        by_type[kind][1] += 1
    out = {
        "trades": len(trades), "labeled_trades": tp + fn, "flagged": tp + fp,
        "precision": round(tp / (tp + fp), 3) if tp + fp else None,
        "recall": round(tp / (tp + fn), 3) if tp + fn else None,
        "event_recall": {k: f"{h}/{n}" for k, (h, n) in sorted(by_type.items())},
    }
    print(json.dumps(out))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
