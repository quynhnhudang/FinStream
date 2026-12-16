"""Generator order ids stay unique across restarts (needs redis-server).

  .venv/bin/python -m pytest -q data_gen
"""
import shutil
import socket
import subprocess
import time

import pytest
import redis

import generator

pytestmark = pytest.mark.skipif(shutil.which("redis-server") is None, reason="redis-server not installed")


@pytest.fixture
def r(tmp_path):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    proc = subprocess.Popen(["redis-server", "--port", str(port), "--save", "", "--dir", str(tmp_path)],
                            stdout=subprocess.DEVNULL)
    client = redis.Redis(port=port)
    for _ in range(100):
        try:
            client.ping()
            break
        except redis.ConnectionError:
            time.sleep(0.05)
    yield client
    proc.terminate()
    proc.wait(timeout=5)


def test_ids_unique_across_restarts(r):
    first = generator.OrderIds(r)
    a = [first() for _ in range(25_000)]          # spans three blocks
    restarted = generator.OrderIds(r)             # new process, same Redis
    b = [restarted() for _ in range(10)]
    assert a == list(range(1, 25_001))
    assert b == list(range(30_001, 30_011))       # rest of the old block is skipped
    assert not set(a) & set(b)
