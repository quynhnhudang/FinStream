"""
Redis Streams consumer for the engine's output streams, with at-least-once
delivery and seq-based de-duplication (README "Delivery guarantees").

  consumer = StreamConsumer(r, group="ml_service", consumer="ml-1")
  while True:
      batch = consumer.poll()
      for item in batch.items:          # engine order (by seq), no duplicates
          handle(item.stream, item.msg)
      consumer.commit(batch)            # XACK + persist the high-water mark

* Consumer group per service; entries stay pending until commit(), so a
  crash before commit means they are delivered again (first thing on
  restart, from this consumer's pending list).
* Every engine event carries "seq" (+1 per event, across both streams). An
  entry whose seq is not above the highest seq already seen on its stream is
  a duplicate (the engine re-sends events after a crash between writing
  them and acknowledging its input) and is skipped. The high-water mark is
  stored in Redis atomically with the XACK, so it survives restarts.
* Items from the two streams are merged by seq, so order events and trades
  are handled in the order the engine produced them. When a stream returns
  a full batch, items beyond its last seq are held back until the other
  stream has caught up.
"""
import json
import logging
from dataclasses import dataclass, field

import redis

log = logging.getLogger(__name__)

DEFAULT_STREAMS = ("trades", "order_events")


@dataclass
class Item:
    stream: str
    entry_id: str
    seq: int | None
    msg: dict


@dataclass
class Batch:
    items: list = field(default_factory=list)      # to handle, in seq order
    skipped: dict = field(default_factory=dict)    # stream -> [entry ids] (duplicates, malformed)


class StreamConsumer:
    def __init__(self, r, group, consumer, streams=DEFAULT_STREAMS, count=500, block_ms=1000):
        self.r = r
        self.group = group
        self.consumer = consumer
        self.streams = tuple(streams)
        self.count = count
        self.block_ms = block_ms
        self._ensure_groups()
        self._reset_state(load=True)

    # ---------- setup ----------
    def _ensure_groups(self):
        for s in self.streams:
            try:
                self.r.xgroup_create(s, self.group, id="0", mkstream=True)
            except redis.ResponseError as e:
                if "BUSYGROUP" not in str(e):
                    raise

    def _hwm_key(self, stream):
        return f"{self.group}:last_seq:{stream}"

    def _reset_state(self, load):
        if load:
            vals = self.r.mget([self._hwm_key(s) for s in self.streams])
            self.committed = {s: int(v or 0) for s, v in zip(self.streams, vals)}
        else:
            self.committed = {s: 0 for s in self.streams}
        self.seen = dict(self.committed)   # highest seq read so far (incl. held back)
        self.held = []                     # fresh items waiting for the other stream
        self.reading_pending = True        # drain our own pending list first ("0"), then ">"

    # ---------- reading ----------
    def poll(self):
        start = "0" if self.reading_pending else ">"
        try:
            resp = self.r.xreadgroup(self.group, self.consumer, {s: start for s in self.streams},
                                     count=self.count,
                                     block=None if self.reading_pending else self.block_ms)
        except redis.ResponseError as e:
            if "NOGROUP" not in str(e):
                raise
            # Stream or group deleted (e.g. Redis data wiped): a new history,
            # whose seq numbering starts again at 1.
            log.warning("consumer group missing; recreating and resetting seq high-water marks")
            self._ensure_groups()
            self.r.delete(*[self._hwm_key(s) for s in self.streams])
            self._reset_state(load=False)
            return Batch()

        batch = Batch()
        got_any = False
        full_upto = {}   # stream -> last seq read, for streams that returned a full batch
        for stream, entries in resp or []:
            stream = stream.decode() if isinstance(stream, bytes) else stream
            got_any = got_any or bool(entries)
            last_seq = None
            for entry_id, fields in entries:
                entry_id = entry_id.decode() if isinstance(entry_id, bytes) else entry_id
                item = self._decode(stream, entry_id, fields)
                if item is None:
                    batch.skipped.setdefault(stream, []).append(entry_id)
                    continue
                if item.seq is not None:
                    if item.seq <= self.seen[stream]:
                        batch.skipped.setdefault(stream, []).append(entry_id)   # duplicate
                        continue
                    self.seen[stream] = item.seq
                    last_seq = item.seq
                self.held.append(item)
            if len(entries) >= self.count and last_seq is not None:
                full_upto[stream] = last_seq

        if self.reading_pending and not got_any:
            # Pending list drained: switch to new entries, in this same call.
            self.reading_pending = False
            more = self.poll()
            for stream, entry_ids in batch.skipped.items():
                more.skipped.setdefault(stream, []).extend(entry_ids)
            return more

        # Everything up to the smallest "full batch" boundary is safe to hand out.
        cutoff = min(full_upto.values()) if full_upto else None
        ready, keep = [], []
        for it in self.held:
            (ready if cutoff is None or it.seq is None or it.seq <= cutoff else keep).append(it)
        self.held = keep
        batch.items = sorted(ready, key=lambda it: (it.seq is None, it.seq or 0))
        return batch

    @staticmethod
    def _decode(stream, entry_id, fields):
        raw = fields.get("data", fields.get(b"data"))
        if raw is None:
            return None
        try:
            msg = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            return None
        if not isinstance(msg, dict):
            return None
        seq = msg.get("seq")
        return Item(stream, entry_id, seq if isinstance(seq, int) else None, msg)

    # ---------- acknowledging ----------
    def commit(self, batch):
        """XACK everything in the batch and persist the per-stream high-water
        mark, atomically (MULTI/EXEC)."""
        ids = {s: list(v) for s, v in batch.skipped.items()}
        for it in batch.items:
            ids.setdefault(it.stream, []).append(it.entry_id)
            if it.seq is not None and it.seq > self.committed[it.stream]:
                self.committed[it.stream] = it.seq
        if not ids:
            return
        pipe = self.r.pipeline(transaction=True)
        for s, entry_ids in ids.items():
            pipe.xack(s, self.group, *entry_ids)
        for s in ids:
            pipe.set(self._hwm_key(s), self.committed[s])
        pipe.execute()
