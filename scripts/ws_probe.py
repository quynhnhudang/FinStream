"""Connects to the ml_service WebSocket for N seconds and prints a JSON
summary of what arrived. Used by scripts/e2e_local.sh.

  python scripts/ws_probe.py ws://127.0.0.1:8799 20 [trades.jsonl]

With a third argument, every trade message is also appended to that file
(used by scripts/live_eval.py).
"""
import asyncio
import json
import sys

import websockets


async def main(url, seconds, dump_path=None):
    dump = open(dump_path, "w") if dump_path else None
    counts = {"messages": 0, "trades": 0, "anomalies": 0, "symbols": set(), "model_trained": None}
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
    try:
        await asyncio.wait_for(consume(), timeout=seconds)
    except asyncio.TimeoutError:
        pass
    counts["symbols"] = sorted(counts["symbols"])
    print(json.dumps(counts))


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], float(sys.argv[2]), sys.argv[3] if len(sys.argv) > 3 else None))
