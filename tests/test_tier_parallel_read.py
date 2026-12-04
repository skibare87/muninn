"""Parallel ranged tier reads (XHC_TIER2_READ_CONCURRENCY, XHC_TIER2_READ_PART_SIZE).

A verify-first tier read of an object of at least two parts is fetched as
concurrent ranged GETs, written at their offsets in any order and hashed in
order, so there is still ONE hash pass and nothing is linked before the whole
object has matched its name. These tests pin:

- the bytes, the TIER-HIT, and the requests the store actually saw;
- that every way a ranged GET can answer wrongly falls through to the
  upstream rather than serving or linking anything;
- that same-length wrong bytes are still caught, by the in-order hash;
- the memory bound: at most `concurrency` parts are held at once;
- that stream mode keeps ONE in-order GET, because a tail-follower needs a
  growing valid prefix and out-of-order writes do not give one.
"""

# ruff: noqa: F811
from __future__ import annotations

import asyncio
import hashlib
import random
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

# `fake` and `hub` are test_tier's fixtures. Pytest finds a fixture by the
# name it is bound to in this module, and a test naming it as a parameter
# reads to the linter as shadowing the import -- hence F811 off for this file.
from test_tier import (  # noqa: F401
    OCI_BODY,
    OCI_DIGEST,
    OCI_WRONG,
    RESOLVE,
    TRUE_BYTES,
    WRONG_BYTES,
    _blob,
    _get,
    _hf_key,
    _oci_upstream,
    _run,
    _tier_settings,
    fake,
    hub,
)

from app import metrics, tier
from app.config import Settings, settings

PART = 7_000  # TRUE_BYTES is 40,000: six parts, the last one short


@pytest.fixture
def parallel(fake, monkeypatch):
    monkeypatch.setattr(settings, "tier", _tier_settings(read_concurrency=3, read_part_size=PART))
    return fake


def _expected_ranges(size: int) -> list[tuple[int, int]]:
    return [(s, min(size, s + PART) - 1) for s in range(PART, size, PART)]


def test_known_positive_parallel_tier_hit(parallel, hub):
    parallel.seed(_hf_key(), TRUE_BYTES)
    r = _run(lambda: _get(RESOLVE))
    assert r.status_code == 200 and r.content == TRUE_BYTES
    assert r.headers["x-xhc-cache"] == "TIER-HIT"
    assert hub.gets == 0
    # Part 0 is the head of the opening GET; every other part is one ranged GET.
    assert sorted(parallel.ranges) == _expected_ranges(len(TRUE_BYTES))
    tier_gets = [op for op in parallel.ops("GET") if op[1] == _hf_key()]
    assert len(tier_gets) == 1 + len(_expected_ranges(len(TRUE_BYTES)))
    snap = metrics.snapshot()
    assert snap["tier_verify"]["verified"] == 1
    assert snap["tier_bytes_read"] == len(TRUE_BYTES)
    assert _blob().read_bytes() == TRUE_BYTES
    assert not list(_blob().parent.glob("*.incomplete"))


def test_same_length_wrong_bytes_are_still_caught(parallel, hub):
    parallel.seed(_hf_key(), WRONG_BYTES)
    r = _run(lambda: _get(RESOLVE))
    assert r.status_code == 200 and r.content == TRUE_BYTES
    assert r.headers["x-xhc-cache"] == "MISS-WAIT"
    assert hub.gets >= 1
    assert metrics.snapshot()["tier_verify"]["mismatch"] == 1
    assert tier.is_bad(_hf_key()) and _hf_key() in parallel.objects


@pytest.mark.parametrize("fault", ["ignore_range", "short_range"])
def test_a_wrong_ranged_answer_falls_through_to_the_hub(parallel, hub, fault):
    """A store that ignores Range (200, whole object) or answers short must not
    be trusted for any byte. Neither is a hash mismatch, so the key is not
    marked bad: the object may be fine and the store's range handling is what
    failed."""
    parallel.seed(_hf_key(), TRUE_BYTES)
    if fault == "ignore_range":
        parallel.ignore_range = True
    else:
        parallel.short_range = {PART * 2}
    r = _run(lambda: _get(RESOLVE))
    assert r.status_code == 200 and r.content == TRUE_BYTES
    assert r.headers["x-xhc-cache"] == "MISS-WAIT"
    assert hub.gets >= 1, "the Hub supplied the bytes"
    assert metrics.snapshot()["tier_verify"].get("mismatch", 0) == 0
    assert not tier.is_bad(_hf_key())
    assert not list(_blob().parent.glob("*.tier.incomplete"))


def test_a_transport_failure_on_one_part_is_retried(parallel, hub):
    parallel.seed(_hf_key(), TRUE_BYTES)
    parallel.fail_range_once = {PART * 3}
    r = _run(lambda: _get(RESOLVE))
    assert r.headers["x-xhc-cache"] == "TIER-HIT" and r.content == TRUE_BYTES
    assert hub.gets == 0
    assert sorted(parallel.ranges) == _expected_ranges(len(TRUE_BYTES))


def test_stream_mode_keeps_one_in_order_get(parallel, hub, monkeypatch):
    monkeypatch.setattr(settings, "tier", _tier_settings(
        read_concurrency=3, read_part_size=PART, read_mode="stream"))
    parallel.seed(_hf_key(), TRUE_BYTES)
    r = _run(lambda: _get(RESOLVE))
    assert r.content == TRUE_BYTES
    assert r.headers["x-xhc-cache"] == "TIER-STREAM"
    assert parallel.ranges == [], "a followed read must never be written out of order"


def test_concurrency_one_is_a_single_get(parallel, hub, monkeypatch):
    monkeypatch.setattr(settings, "tier", _tier_settings(read_concurrency=1, read_part_size=PART))
    parallel.seed(_hf_key(), TRUE_BYTES)
    r = _run(lambda: _get(RESOLVE))
    assert r.headers["x-xhc-cache"] == "TIER-HIT" and r.content == TRUE_BYTES
    assert parallel.ranges == []


def test_oci_blob_parallel_known_positive_and_wrong_bytes(parallel, monkeypatch):
    calls = _oci_upstream(monkeypatch)
    key = tier.oci_blob_key("ghcr.io", OCI_DIGEST)
    parallel.seed(key, OCI_BODY)
    r = _run(lambda: _get(f"/v2/ghcr.io/org/img/blobs/{OCI_DIGEST}"))
    assert r.status_code == 200 and r.content == OCI_BODY
    assert r.headers["x-xhc-cache"] == "TIER-HIT"
    assert calls == [] and parallel.ranges, "served from the tier, in parts"


def test_oci_blob_parallel_wrong_bytes_fall_through(parallel, monkeypatch):
    calls = _oci_upstream(monkeypatch)
    key = tier.oci_blob_key("ghcr.io", OCI_DIGEST)
    parallel.seed(key, OCI_WRONG)
    r = _run(lambda: _get(f"/v2/ghcr.io/org/img/blobs/{OCI_DIGEST}"))
    assert r.status_code == 200 and r.content == OCI_BODY
    assert calls == [f"blobs/{OCI_DIGEST}"]
    assert parallel.ranges, "the parallel path was the one exercised"
    assert tier.is_bad(key)


# ---------------------------------------------------------------------------
# the reader itself: order, memory bound, failure cleanup
# ---------------------------------------------------------------------------


class _Head:
    """Stands in for the response open_read returned: part 0 comes from it."""

    def __init__(self, body: bytes):
        self.headers = {"content-length": str(len(body))}
        self._body = body

    async def aiter_bytes(self, n=None):
        for i in range(0, len(self._body), 1000):
            yield self._body[i:i + 1000]


def test_parts_arriving_out_of_order_hash_in_order_and_memory_is_bounded(
        fake, monkeypatch, tmp_path):
    body = random.Random(7).randbytes(100_000)
    part, conc = 4_000, 4
    held = 0
    peak = 0
    rng = random.Random(11)
    real_update_calls: list[int] = []

    async def fake_get_part(key, start, end, size):
        nonlocal held, peak
        held += 1  # a slot is taken before the fetch starts
        peak = max(peak, held)
        await asyncio.sleep(rng.random() / 200)  # finish in a shuffled order
        return body[start:end + 1]

    class _H:
        def __init__(self):
            self._h = hashlib.sha256()

        def update(self, data):
            nonlocal held
            real_update_calls.append(len(data))
            if len(real_update_calls) > 1:  # part 0 did not come from _get_part
                held -= 1
            self._h.update(data)

        def hexdigest(self):
            return self._h.hexdigest()

    monkeypatch.setattr(tier, "_get_part", fake_get_part)
    out = tmp_path / "out"
    got, n = asyncio.run(tier._parallel_into("k", _Head(body), out, len(body), _H(), part, conc))
    assert got == hashlib.sha256(body).hexdigest() and n == len(body)
    assert out.read_bytes() == body
    assert peak <= conc, f"{peak} parts held at once, bound is {conc}"
    assert peak >= 2, "known positive: the fetches really did overlap"


def test_a_failed_part_cancels_the_rest_and_raises_an_http_error(fake, monkeypatch, tmp_path):
    import httpx

    body = bytes(range(256)) * 200
    started: list[int] = []

    async def fake_get_part(key, start, end, size):
        started.append(start)
        if start == 4_000:
            raise tier.TierRangeError("boom")
        await asyncio.sleep(0.05)
        return body[start:end + 1]

    monkeypatch.setattr(tier, "_get_part", fake_get_part)
    with pytest.raises(httpx.HTTPError):
        asyncio.run(tier._parallel_into("k", _Head(body), tmp_path / "o", len(body), None,
                                        2_000, 4))
    assert len(started) < len(body) // 2_000, "the remaining parts were never requested"


# ---------------------------------------------------------------------------
# configuration
# ---------------------------------------------------------------------------


def _env(monkeypatch, **kv):
    for k in list(__import__("os").environ):
        if k.startswith("XHC_TIER2"):
            monkeypatch.delenv(k)
    monkeypatch.setenv("XHC_TIER2", "s3://b")
    monkeypatch.setenv("XHC_TIER2_ACCESS_KEY_ID", "a")
    monkeypatch.setenv("XHC_TIER2_SECRET_ACCESS_KEY", "b")
    for k, v in kv.items():
        monkeypatch.setenv(k, v)


def test_read_knobs_default_and_parse(monkeypatch):
    _env(monkeypatch)
    t = Settings.from_env().tier
    assert (t.read_concurrency, t.read_part_size) == (4, 32 * 1024**2)
    _env(monkeypatch, XHC_TIER2_READ_CONCURRENCY="8", XHC_TIER2_READ_PART_SIZE="16M")
    t = Settings.from_env().tier
    assert (t.read_concurrency, t.read_part_size) == (8, 16 * 1024**2)


@pytest.mark.parametrize("var,val", [("XHC_TIER2_READ_CONCURRENCY", "0"),
                                     ("XHC_TIER2_READ_PART_SIZE", "512K")])
def test_bad_read_knobs_are_refused(monkeypatch, var, val):
    _env(monkeypatch, **{var: val})
    with pytest.raises(ValueError):
        Settings.from_env()
