"""Connects to the ml_service WebSocket for N seconds and prints a JSON
summary of what arrived. Used by scripts/e2e_local.sh.

  python scripts/ws_probe.py ws://127.0.0.1:8799 20 [trades.jsonl]

With a third argument, every trade message is also appended to that file
(used by scripts/live_eval.py). Depth messages are counted and checked:
bids strictly descending, asks strictly ascending, and never crossed.
"""
import asyncio
import json
import sys

import websockets


def depth_ok(msg):
    bids = [p for p, _ in msg["bids"]]
    asks = [p for p, _ in msg["asks"]]
    if any(q <= 0 for _, q in msg["bids"] + msg["asks"]):
        return False
    if bids != sorted(set(bids), reverse=True) or asks != sorted(set(asks)):
        return False
    return not (bids and asks and bids[0] >= asks[0])


async def main(url, seconds, dump_path=None):
    dump = open(dump_path, "w") if dump_path else None
    counts = {"messages": 0, "trades": 0, "anomalies": 0, "symbols": set(), "model_trained": None,
              "depth": 0, "depth_bad": 0, "depth_bad_examples": []}
    async def consume():
        async with websockets.connect(url) as ws:
            async for raw in ws:
                counts["messages"] += 1
                msg = json.loads(raw)
                if msg.get("type") == "trade":
                    if dump:
                        dump.write(raw if isinstance(raw, str) else raw.decode())
                        dump.write("\n")
                    counts["trades"] += 1
                    counts["anomalies"] += bool(msg.get("is_anomaly"))
                    counts["symbols"].add(msg["symbol"])
                    counts["model_trained"] = msg.get("model_trained")
                elif msg.get("type") == "depth":
                    counts["depth"] += 1
                    if not depth_ok(msg):
                        counts["depth_bad"] += 1
                        if len(counts["depth_bad_examples"]) < 3:
                            counts["depth_bad_examples"].append(msg)
    try:
        await asyncio.wait_for(consume(), timeout=seconds)
    except asyncio.TimeoutError:
        pass
    counts["symbols"] = sorted(counts["symbols"])
    print(json.dumps(counts))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], float(sys.argv[2]), sys.argv[3] if len(sys.argv) > 3 else None))
