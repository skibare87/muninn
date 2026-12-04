"""The object-store second tier (XHC_TIER2).

An optional S3-compatible bucket between the local disk and the upstream. On a
local miss, content is read from the bucket before the upstream; after a
verified ingest it is copied to the bucket in the background. Off unless
XHC_TIER2 is set, and every entry point here returns early when it is not.

THE SPLIT THIS IS BUILT ON.

- CONTENT is named by its own hash: an HF blob by its ETag (a sha256 for an
  LFS/Xet file, a git blob id for any other), an OCI blob or manifest by its
  digest. The value it is checked against comes from the REQUEST -- the Hub's
  HEAD, the digest in the URL, or a signed index entry -- and never from the
  object itself. A bucket can withhold content; it cannot forge it.
- MAPPINGS (revision -> commit -> file -> etag, tag -> digest) are only as
  trustworthy as whoever can write the bucket. They are written here as an
  index -- HMAC-signed when XHC_TIER2_INDEX_KEY is set, marked unsigned when it
  is not -- and READ only by app/tierrestore.py, when the Hub or a registry
  cannot answer.
  That reader verifies the signature with the configured key and refuses an
  unsigned entry unless XHC_TIER2_RESTORE_UNSIGNED is on.

ONE HASH PASS, IN BOTH DIRECTIONS. A tier read hashes the bytes as they land in
a temporary file and renames it into place only on a match -- it never fetches
and then re-reads to hash. A write-back reads each byte of the local file once,
hashes it in the same pass, and sends it. On a deployment where hashing one
49.9 GB file took 432 s, a second pass is minutes per file.

MUNINN NEVER DELETES FROM THE TIER. There is no delete call in this module. The
only DELETE the client can issue is AbortMultipartUpload, which discards parts
of an upload this process started and never completed; it removes no object.
Retention is the operator's cost decision.

THE TIER FAILS OPEN TO THE UPSTREAM. It is an accelerator and an archive, never
the authority: an outage, a 401, a 5xx or a mismatch all fall through to the
Hub or the registry.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import socket
import time
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import quote, urlparse

import filelock
import httpx

from . import cachefs, contenthash, metrics, ocistore, s3client, shutdown
from .config import settings

log = logging.getLogger("xhc.tier")

# HF content comes in two shapes, both verified by app/contenthash.py -- the
# same rule jobs.verify_ingested applies, never a second copy of it: a sha256
# (LFS/Xet files) and a git blob id, sha1(b"blob <size>\0" + content), for the
# small files a model cannot load without (config.json, tokenizers).
_SHA256_RE = contenthash.SHA256_RE
_SAFE = re.compile(r"[^A-Za-z0-9._-]")
CHUNK = 4 * 1024 * 1024
# Transport failures are retried; an HTTP status is an answer and is not.
RETRYABLE = (httpx.TransportError,)
BACKOFF_S: tuple[float, ...] = (1, 4, 15, 45)
# How long an unhealthy tier waits before probing again.
REPROBE_S = 60.0
MANIFEST_MAX = 32 * 1024 * 1024
INDEX_VERSION = "muninn-tier-index-v1"
# How an index object says whether it is signed, in the object itself: a field
# of a commit object's JSON body, and user metadata on a ref or tag object.
AUTH_SIGNED = "hmac-sha256-v1"
AUTH_UNSIGNED = "unsigned"

# ---------------------------------------------------------------------------
# state
# ---------------------------------------------------------------------------


@dataclass
class _State:
    client: s3client.S3Client | None = None
    http: httpx.AsyncClient | None = None
    healthy: bool = False
    probe: dict = field(default_factory=dict)
    last_error: str | None = None
    # Keys whose bytes failed verification this process. Never read again, so
    # the retry goes to the upstream; never deleted, because nothing here
    # deletes from the tier. Reported on /_cache/status instead.
    bad: set[str] = field(default_factory=set)
    queue: asyncio.Queue | None = None
    tasks: list[asyncio.Task] = field(default_factory=list)
    reconcile: dict = field(default_factory=dict)
    refs_written: set[tuple] = field(default_factory=set)
    healthy_event: asyncio.Event | None = None
    # Whether start() built `client` (and so stop() must discard it), as opposed
    # to a test installing one with use_client().
    owns_client: bool = False


_s = _State()


def cfg():
    return settings.tier


def enabled() -> bool:
    return settings.tier is not None


def readable() -> bool:
    return enabled() and cfg().read and _s.healthy


def writable() -> bool:
    return enabled() and cfg().write


def instance_id() -> str:
    return _SAFE.sub("_", socket.gethostname()) or "muninn"


def reset_for_tests() -> None:
    global _s  # noqa: PLW0603 - test helper
    _s = _State()
    from . import tierrestore  # the index reader; it imports this module

    tierrestore.reset_for_tests()


def use_client(client: s3client.S3Client, healthy: bool = True) -> None:
    """Install a client directly. Tests use this; start() builds its own."""
    _s.client = client
    _s.healthy = healthy
    _ensure_queue()


def _ensure_queue() -> asyncio.Queue:
    if _s.queue is None:
        _s.queue = asyncio.Queue(maxsize=cfg().queue_max if enabled() else 0)
    return _s.queue


def build_client(http: httpx.AsyncClient | None = None) -> s3client.S3Client:
    t = cfg()
    http = http or httpx.AsyncClient(timeout=httpx.Timeout(60.0), follow_redirects=False)
    _s.http = http
    if t.credentials == "gcp-metadata":
        creds = s3client.GcpMetadataToken(http)
    else:
        creds = s3client.StaticKeys(t.access_key_id, t.secret_access_key)
    return s3client.S3Client(
        endpoint=t.endpoint, bucket=t.bucket, region=t.region, path_style=t.path_style,
        creds=creds, client=http, gcs=t.scheme == "gs",
    )


def _mark_unhealthy(reason: str) -> None:
    if _s.healthy:
        log.error("TIER DISABLED until the next probe: %s. Serving falls through "
                  "to the upstream.", reason)
    _s.healthy = False
    _s.last_error = reason
    if _s.healthy_event is not None:
        _s.healthy_event.clear()


def _mark_healthy() -> None:
    _s.healthy = True
    if _s.healthy_event is not None:
        _s.healthy_event.set()


# ---------------------------------------------------------------------------
# keys
# ---------------------------------------------------------------------------


def _base() -> str:
    p = cfg().prefix
    return f"{p}/v1" if p else "v1"


def hf_host() -> str:
    return _SAFE.sub("_", urlparse(settings.upstream).netloc or "hub")


def _hf_repo(repo_type: str, repo_id: str) -> str:
    return f"{hf_host()}/{repo_type}s/{repo_id}"


def hf_content_prefix(repo_type: str, repo_id: str) -> str:
    return f"{_base()}/content/hf/{_hf_repo(repo_type, repo_id)}/sha256/"


def hf_content_key(repo_type: str, repo_id: str, etag: str) -> str:
    return hf_content_prefix(repo_type, repo_id) + etag


def hf_git_content_key(repo_type: str, repo_id: str, etag: str) -> str:
    """A non-LFS file, named by its git blob id."""
    return f"{_base()}/content/hf/{_hf_repo(repo_type, repo_id)}/gitsha1/{etag}"


def hf_blob_key(repo_type: str, repo_id: str, etag: str) -> str | None:
    """The content key for an HF ETag of either shape; None for neither."""
    kind = contenthash.etag_kind(etag)
    if kind == "sha256":
        return hf_content_key(repo_type, repo_id, etag)
    if kind == "gitsha1":
        return hf_git_content_key(repo_type, repo_id, etag)
    return None


def _oci_sharded(upstream: str, kind: str, digest: str) -> str:
    hexpart = digest.split(":", 1)[1]
    return f"{_base()}/content/oci/{_SAFE.sub('_', upstream)}/{kind}/sha256/{hexpart[:2]}/{hexpart}"


def oci_blob_key(upstream: str, digest: str) -> str:
    return _oci_sharded(upstream, "blobs", digest)


def oci_manifest_key(upstream: str, digest: str) -> str:
    return _oci_sharded(upstream, "manifests", digest)


def hf_commit_index_key(repo_type: str, repo_id: str, commit: str, path: str) -> str:
    return (f"{_base()}/index/hf/{_hf_repo(repo_type, repo_id)}/commits/{commit}/"
            f"{quote(path, safe='')}.json")


def _observed(t: float) -> str:
    # Fixed width, so "the greatest observed_at" is also the lexically greatest
    # key and a reader can take the last entry of a sorted LIST.
    return f"{int(t * 1000):015d}"


def hf_ref_index_key(repo_type: str, repo_id: str, ref: str, observed_at: float,
                     commit: str) -> str:
    return (f"{_base()}/index/hf/{_hf_repo(repo_type, repo_id)}/refs/{quote(ref, safe='')}/"
            f"{_observed(observed_at)}-{commit}")


def oci_tag_index_key(upstream: str, repo: str, tag: str, observed_at: float,
                      digest: str) -> str:
    return (f"{_base()}/index/oci/{_SAFE.sub('_', upstream)}/tags/{repo}/{tag}/"
            f"{_observed(observed_at)}-{digest}")


def probe_key(suffix: str = "") -> str:
    return f"{_base()}/_probe/{instance_id()}{suffix}"


def index_sig(kind: str, host: str, repo: str, ref_or_commit: str, path: str,
              value: str, size: int, observed_at: str = "") -> str:
    """HMAC over a canonical, unambiguous encoding of one mapping.

    The key comes from configuration and is never stored in the bucket, so the
    expected value comes from an authority a bucket writer does not hold. A hash
    stored beside the object by the same writer would prove nothing.

    observed_at is signed as well, for refs and tags. Without it, anyone who can
    write the bucket could copy an old signed observation under a newer name and
    roll a ref back with a valid signature.
    """
    canon = json.dumps([INDEX_VERSION, kind, host, repo, ref_or_commit, path, value, size,
                        observed_at], separators=(",", ":"))
    return hmac.new(cfg().index_key, canon.encode(), hashlib.sha256).hexdigest()


def index_sig_ok(sig: object, kind: str, host: str, repo: str, ref_or_commit: str,
                 path: str, value: str, size: int, observed_at: str = "") -> bool:
    """Whether `sig` is the signature THIS configuration would have written.

    The expected value is recomputed from the configured key and from what the
    READER asked for (host, repo, ref or commit, path, and the observation time
    taken from the object's NAME), plus the value the entry claims. Nothing
    from the bucket is trusted to say what the signature should be. An entry
    copied to another repo, path or observation time fails, because those are
    signed and are taken from the request, not from the entry. The version is
    signed too: it is INDEX_VERSION, the constant, never the entry's own field.

    False without a key: an unverifiable signature is not a valid one.
    """
    if not cfg().index_key or not isinstance(sig, str):
        return False
    want = index_sig(kind, host, repo, ref_or_commit, path, value, size, observed_at)
    return hmac.compare_digest(want, sig)


# ---------------------------------------------------------------------------
# reads
# ---------------------------------------------------------------------------


class TierReadFailed(Exception):
    """A tier read failed after bytes had already been exposed to a follower
    (stream mode only). The job must end in error rather than fall through,
    because a follower has been sent a prefix it cannot un-receive."""


def is_bad(key: str) -> bool:
    return key in _s.bad


def mark_bad(key: str, why: str) -> None:
    metrics.record_tier_verify("mismatch")
    _s.bad.add(key)
    log.error("TIER CONTENT MISMATCH at %s: %s. Bytes discarded, nothing linked; "
              "this key will not be read again by this process and the request "
              "falls through to the upstream. The object is NOT deleted from the "
              "tier -- Muninn never deletes there. Inspect it.", key, why)


async def open_read(key: str, proto: str, kind: str,
                    expected_size: int | None = None) -> httpx.Response | None:
    """GET a key, streamed. Returns a 200 response or None, never raises.

    None covers every way the tier cannot help: not configured for reads,
    unhealthy, a known-bad key, absent, refused, or failing. The caller falls
    through to the upstream in all of them.
    """
    if not readable() or key in _s.bad:
        return None
    try:
        resp = await _s.client.get(key)
    except s3client.TierAuthError as exc:
        metrics.record_tier_request(proto, kind, "error")
        _mark_unhealthy(str(exc))
        return None
    except httpx.HTTPError as exc:
        metrics.record_tier_request(proto, kind, "error")
        _s.last_error = f"GET {key}: {type(exc).__name__}: {exc}"
        log.warning("tier read failed, falling through to upstream: %s", _s.last_error)
        return None
    if resp.status_code == 200:
        if expected_size is not None:
            got = resp.headers.get("content-length")
            if got is not None and int(got) != expected_size:
                await resp.aclose()
                metrics.record_tier_request(proto, kind, "hit")
                mark_bad(key, f"size {got} != expected {expected_size}")
                return None
        metrics.record_tier_request(proto, kind, "hit")
        return resp
    await resp.aclose()
    if resp.status_code == 404:
        metrics.record_tier_request(proto, kind, "miss")
    elif resp.status_code == 403:
        metrics.record_tier_request(proto, kind, "refused")
        _s.last_error = f"GET {key}: 403"
    else:
        metrics.record_tier_request(proto, kind, "error")
        _s.last_error = f"GET {key}: {resp.status_code}"
    return None


class TierRangeError(httpx.HTTPError):
    """A ranged GET answered with something other than exactly the bytes asked
    for: not a 206, a Content-Range for other bytes, or a short body. An
    httpx.HTTPError, so every caller's existing mid-body failure handling
    (fall through to the upstream, or end a stream job in error) applies."""


def _write_and_hash(fh, h, chunk: bytes, flush: bool) -> None:
    fh.write(chunk)
    h.update(chunk)
    if flush:
        fh.flush()


async def hash_into(resp: httpx.Response, tmp: Path, flush: bool,
                    hasher=None) -> tuple[str, int]:
    """Stream a response into `tmp`, hashing each chunk as it is written.

    THE ONE HASH PASS: the digest returned here is the only one ever computed
    over these bytes. The caller compares it and renames; nothing re-reads.
    `flush` makes growth visible to a tail-follower (stream mode only).
    `hasher` defaults to sha256; an HF git-blob file passes
    contenthash.hasher_for(etag, size).

    The write and the hash run in a worker thread, one chunk at a time and in
    order: on the event loop they stalled every other request for the length
    of each 4 MiB chunk, for the whole of a multi-GB fill.
    """
    h = hasher if hasher is not None else hashlib.sha256()
    written = 0
    tmp.parent.mkdir(parents=True, exist_ok=True)
    try:
        with open(tmp, "wb") as fh:
            # The OCI stale-partial sweep's ownership signal (ocistore.hold_partial).
            ocistore.hold_partial(fh)
            async for chunk in resp.aiter_bytes(CHUNK):
                await asyncio.to_thread(_write_and_hash, fh, h, chunk, flush)
                written += len(chunk)
    finally:
        metrics.record_tier_bytes(read=written)
    return h.hexdigest(), written


async def read_into(key: str, resp: httpx.Response, tmp: Path, *, flush: bool,
                    hasher=None) -> tuple[str, int]:
    """Read a tier object that open_read has answered 200 into `tmp`, hashed.

    One GET (hash_into) when the read is followed (`flush`, stream mode: a
    tail-follower needs a growing valid prefix, which only an in-order write
    gives), when the size is unknown, when XHC_TIER2_READ_CONCURRENCY is 1, or
    when the object is under two parts. Otherwise concurrent ranged GETs
    (_parallel_into). The caller still owns `resp` and closes it.
    """
    t = cfg()
    try:
        size = int(resp.headers.get("content-length") or -1)
    except ValueError:
        size = -1
    if flush or t.read_concurrency <= 1 or size < 2 * t.read_part_size:
        return await hash_into(resp, tmp, flush=flush, hasher=hasher)
    return await _parallel_into(key, resp, tmp, size, hasher, t.read_part_size,
                                t.read_concurrency)


async def _first_part(resp: httpx.Response, n: int) -> bytes:
    """The first `n` bytes of the open response. The rest of its body is never
    read; the caller closes it, which drops that connection."""
    parts: list[bytes] = []
    got = 0
    async for chunk in resp.aiter_bytes(CHUNK):
        parts.append(chunk)
        got += len(chunk)
        if got >= n:
            break
    data = b"".join(parts)[:n]
    if len(data) != n:
        raise TierRangeError(f"body ended after {len(data)} of the first {n} bytes")
    return data


async def _get_part(key: str, start: int, end: int, size: int) -> bytes:
    """Bytes start..end (inclusive), checked to be exactly those bytes. A
    transport error is retried with the same backoff as every other tier call;
    a wrong answer is not, because a store that answered wrongly once will."""
    want = f"bytes {start}-{end}/{size}"

    async def once() -> bytes:
        r = await _s.client.get_range(key, start, end)
        if r.status_code != 206:
            raise TierRangeError(f"ranged GET {start}-{end} of {key} answered {r.status_code}")
        if (r.headers.get("content-range") or "").strip() != want:
            raise TierRangeError(f"ranged GET of {key}: asked {want}, "
                                 f"got {r.headers.get('content-range')!r}")
        if len(r.content) != end - start + 1:
            raise TierRangeError(f"ranged GET {start}-{end} of {key}: "
                                 f"{len(r.content)} bytes")
        return r.content

    return await _retry(once, f"GET {key} {start}-{end}")


async def _parallel_into(key: str, resp: httpx.Response, tmp: Path, size: int, hasher,
                         part: int, concurrency: int) -> tuple[str, int]:
    """Fetch an object as concurrent ranged GETs, still with ONE hash pass.

    Part 0 is the head of the GET open_read already made; the rest are ranged
    GETs. Each part is written at its offset as it arrives, in any order, and
    hashed strictly in order from memory, so the digest is the same one a
    single GET would have produced and nothing is re-read.

    Nothing follows this file (verify-first only), which is what makes
    out-of-order writes safe: its size says nothing about which bytes have
    landed. Memory is bounded at `concurrency` parts: a part holds a slot
    from the moment its fetch starts until it has been hashed, and slots are
    taken in part order, so the part the hasher is waiting for always has one.
    """
    h = hasher if hasher is not None else hashlib.sha256()
    nparts = -(-size // part)
    slots = asyncio.Semaphore(concurrency)
    tmp.parent.mkdir(parents=True, exist_ok=True)
    written = 0
    loop = asyncio.get_running_loop()
    # started[i] resolves to part i's fetch task once it holds a slot.
    started: list[asyncio.Future] = [loop.create_future() for _ in range(nparts)]
    try:
        with open(tmp, "wb") as fh:
            ocistore.hold_partial(fh)
            fd = fh.fileno()

            async def fetch(i: int) -> bytes:
                start = i * part
                end = min(size, start + part) - 1
                data = (await _first_part(resp, end + 1) if i == 0
                        else await _get_part(key, start, end, size))
                await asyncio.to_thread(os.pwrite, fd, data, start)
                return data

            async def schedule() -> None:
                for i in range(nparts):
                    await slots.acquire()
                    started[i].set_result(asyncio.create_task(fetch(i)))

            scheduler = asyncio.create_task(schedule())
            try:
                for i in range(nparts):
                    data = await (await started[i])
                    # Drop the future: it holds the task, and the task holds
                    # the part's bytes for as long as anything references it.
                    started[i] = None  # type: ignore[call-overload]
                    await asyncio.to_thread(h.update, data)
                    written += len(data)
                    del data
                    slots.release()
            finally:
                scheduler.cancel()
                rest = [f.result() for f in started
                        if f is not None and f.done() and not f.cancelled()]
                for t in rest:
                    t.cancel()
                # Awaits every unconsumed part, so none of their failures is
                # left as an unretrieved task exception.
                await asyncio.gather(scheduler, *rest, return_exceptions=True)
    finally:
        metrics.record_tier_bytes(read=written)
    return h.hexdigest(), written


def hf_lock(repo_type: str, repo_id: str, etag: str) -> filelock.FileLock:
    """huggingface_hub's own per-blob lock, so a tier fill and an hf_hub_download
    of the same blob in another job never write the same .incomplete file.

    thread_local=False: it is acquired and released from worker threads that
    need not be the same one. flock is per open file, so this conflicts with
    huggingface_hub's own FileLock on the same path even inside one process.
    """
    p = cachefs.hub_lock_path(cachefs.repo_folder_name(repo_id, repo_type), etag)
    p.parent.mkdir(parents=True, exist_ok=True)
    return filelock.FileLock(str(p), thread_local=False)


# (repo folder, etag) of every tier fill in flight in this process, from before
# it takes the blob's lock until after its partial is renamed or removed. The
# HF partial sweep reads it (cachefs.owns_partial) from a worker thread; a dict
# membership test needs no lock. A count, because two fills of one blob can be
# in flight at once (one waiting on the lock) and the first to end must not
# disown the second.
_filling: dict[tuple[str, str], int] = {}


def owns_partial(folder: str, etag: str) -> bool:
    """Whether a tier fill in THIS process owns that blob's partial."""
    return (folder, etag) in _filling


async def _fill_blob(repo_type: str, repo_id: str, etag: str, size: int | None, *,
                     stream: bool = False, on_answer=None, restore: bool = False) -> bool:
    """Put blobs/<etag> in place from the tier, verified, under huggingface_hub's
    own per-blob lock. Returns True only when the tier's bytes landed.

    The one routine for a file miss, a prewarm and an index restore, so all of
    them keep the same guarantees: one hash pass, rename only on a match, a
    mismatch marked bad and never deleted from the tier.

    A git-blob ETag needs `size`: the id covers the length (contenthash). A
    restore ignores XHC_TIER2_MIN_SIZE, which is a speed knob for when the Hub
    can answer; when it cannot, the tier is the only source.

    `on_answer` is called once the tier has answered 200, before any body byte
    is read. `stream` writes where a tail-follower looks (file misses under
    XHC_TIER2_READ_MODE=stream only); a failure after that raises
    TierReadFailed instead of falling through, because a follower has already
    been sent a prefix it cannot un-receive.
    """
    t = cfg()
    kind = contenthash.etag_kind(etag)
    if not readable() or kind is None:
        return False
    if kind == "gitsha1" and size is None:
        return False
    if not restore and (size or 0) < t.min_size:
        return False
    key = hf_blob_key(repo_type, repo_id, etag)
    if key in _s.bad:
        return False
    blobs = Path(settings.cache_dir) / cachefs.repo_folder_name(repo_id, repo_type) / "blobs"
    blob = blobs / etag
    if blob.exists():
        return False
    owner = (cachefs.repo_folder_name(repo_id, repo_type), etag)
    _filling[owner] = _filling.get(owner, 0) + 1
    try:
        return await _fill_blob_locked(repo_type, repo_id, etag, size, key, blobs, blob,
                                       stream=stream, on_answer=on_answer)
    finally:
        if _filling.get(owner, 0) <= 1:
            _filling.pop(owner, None)
        else:
            _filling[owner] -= 1


async def _fill_blob_locked(repo_type: str, repo_id: str, etag: str, size: int | None,
                            key: str, blobs: Path, blob: Path, *,
                            stream: bool, on_answer) -> bool:
    lock = hf_lock(repo_type, repo_id, etag)
    # ACQUIRE AND RELEASE ON THE SAME THREAD. filelock (3.32 here) records who
    # holds a lock in a PER-THREAD registry. Acquired in one to_thread worker
    # and released in another, the release cleared nothing, and the acquiring
    # pool thread kept a stale "held" entry: the next FileLock on this blob to
    # land on that thread -- another fill, or huggingface_hub's own lock inside
    # hf_hub_download -- raised "Deadlock ... already held by a different
    # FileLock instance in this thread". Seen as an intermittent 500 on a blob
    # filled twice in one process. One single-thread executor per fill.
    loop = asyncio.get_running_loop()
    holder = concurrent.futures.ThreadPoolExecutor(max_workers=1,
                                                   thread_name_prefix="tier-lock")
    try:
        await loop.run_in_executor(holder, lock.acquire)
    except BaseException:
        holder.shutdown(wait=False)
        raise
    try:
        if blob.exists():
            return False
        resp = await open_read(key, "hf", "blob", size)
        if resp is None:
            return False
        if on_answer is not None:
            on_answer()
        # verify-first writes where tail_follow does not look, so no client
        # sees a byte before the hash has matched. stream writes to the path
        # tail_follow follows, and is documented as serving unverified bytes.
        tmp = blobs / (f"{etag}.incomplete" if stream else f"{etag}.tier.incomplete")
        try:
            got, _n = await read_into(key, resp, tmp, flush=stream,
                                      hasher=contenthash.hasher_for(etag, size))
        except (httpx.HTTPError, OSError) as exc:
            tmp.unlink(missing_ok=True)
            metrics.record_tier_request("hf", "blob", "error")
            _s.last_error = f"GET {key} failed mid-body: {exc}"
            if stream:
                raise TierReadFailed(_s.last_error) from exc
            return False
        finally:
            await resp.aclose()
        if got != etag:
            tmp.unlink(missing_ok=True)
            mark_bad(key, f"expected {contenthash.etag_kind(etag)} {etag}, computed {got}")
            if stream:
                raise TierReadFailed(f"tier bytes for {etag} failed verification")
            return False
        os.replace(tmp, blob)
        metrics.record_tier_verify("verified")
        return True
    finally:
        try:
            await loop.run_in_executor(holder, lock.release)
        finally:
            holder.shutdown(wait=False)


async def fill_hf_blob(job) -> bool:
    """A file miss: try the tier before hf_hub_download.

    Returns True when the blob is now present and came from the tier. The
    download that follows then finds it and only creates the snapshot link.

    Sets job.tier_source as soon as the tier has answered 200, which is the
    moment serve_file needs in order to choose how to answer the client. It is
    never cleared: a request that sees it waits for the job, whether the tier's
    bytes verified or the job fell through to the Hub. job.served_from says
    which of the two happened.
    """

    def _answered() -> None:
        job.tier_source = True
        job.tier_decided.set()

    ok = await _fill_blob(job.repo_type, job.repo_id, job.etag or "", job.expected_size,
                          stream=cfg().read_mode == "stream", on_answer=_answered)
    if ok:
        job.served_from = "tier"
    return ok


async def fill_snapshot(repo_type: str, repo_id: str,
                        expected: dict[str, tuple[int | None, str | None]]) -> set[str]:
    """A prewarm: fill every expected sha256 blob from the tier first.

    `expected` is the prewarm's own listing, path -> (size, sha256 or None),
    already filtered by its allow_patterns. snapshot_download then runs as
    before: it finds these blobs present and only links them, and fetches the
    rest -- git-blob files, tier misses, and anything that failed verification
    -- from the Hub.

    Always verify-first: nothing tail-follows a prewarm. At most
    XHC_SNAPSHOT_MAX_WORKERS fills run at once, the same bound the Hub fetch
    uses, because each holds a connection and a file and the node matters.

    Returns the ETags that landed from the tier. The job's verification skips
    exactly these (they were hashed as they arrived) and the write-back does
    not re-upload them.
    """
    if not readable():
        return set()
    wanted: dict[str, int | None] = {}
    for size, sha in expected.values():
        if sha and _SHA256_RE.match(sha):
            wanted[sha] = size  # one fill per blob, however many paths name it
    if not wanted:
        return set()
    sem = asyncio.Semaphore(max(1, settings.snapshot_max_workers))

    async def one(etag: str, size: int | None) -> str | None:
        async with sem:
            return etag if await _fill_blob(repo_type, repo_id, etag, size) else None

    got = await asyncio.gather(*(one(e, s) for e, s in wanted.items()))
    filled = {e for e in got if e}
    log.info("prewarm %s/%s: %d of %d sha256 blob(s) filled from the tier",
             repo_type, repo_id, len(filled), len(wanted))
    return filled


async def read_oci_manifest(upstream: str, digest: str) -> tuple[bytes, str] | None:
    """A manifest by digest from the tier, verified in the same pass it is read.

    Returns (verbatim bytes, media type) or None. The media type travels as the
    object's Content-Type, which every S3-compatible store returns as stored.
    """
    key = oci_manifest_key(upstream, digest)
    resp = await open_read(key, "oci", "manifest")
    if resp is None:
        return None
    h = hashlib.sha256()
    parts: list[bytes] = []
    total = 0
    try:
        async for chunk in resp.aiter_bytes():
            total += len(chunk)
            if total > MANIFEST_MAX:
                mark_bad(key, f"manifest larger than {MANIFEST_MAX} bytes")
                return None
            h.update(chunk)
            parts.append(chunk)
        media = resp.headers.get("content-type") or "application/vnd.oci.image.manifest.v1+json"
    except httpx.HTTPError as exc:
        metrics.record_tier_request("oci", "manifest", "error")
        _s.last_error = f"GET {key} failed mid-body: {exc}"
        return None
    finally:
        metrics.record_tier_bytes(read=total)
        await resp.aclose()
    got = "sha256:" + h.hexdigest()
    if got != digest:
        mark_bad(key, f"expected {digest}, computed {got}")
        return None
    metrics.record_tier_verify("verified")
    return b"".join(parts), media


# ---------------------------------------------------------------------------
# write-back
# ---------------------------------------------------------------------------


@dataclass
class Upload:
    kind: str  # "content" | "index"
    key: str
    path: Path | None = None
    sha256: str | None = None  # hex; for content, the object's NAME
    # What the NAME is a hash of, and so how the upload re-verifies the bytes:
    # "sha256", or "gitsha1" for an HF non-LFS file (contenthash's rule).
    name_kind: str = "sha256"
    content_type: str | None = None
    body: bytes = b""
    metadata: dict[str, str] = field(default_factory=dict)
    # Index objects that must follow this content, never precede it.
    then: list[Upload] = field(default_factory=list)
    # Index objects only: whether it carries a signature.
    signed: bool = False


def enqueue(item: Upload) -> bool:
    """Non-blocking. Overflow is dropped and counted; the reconciler finds it."""
    if not writable():
        return False
    q = _ensure_queue()
    try:
        q.put_nowait(item)
        return True
    except asyncio.QueueFull:
        metrics.record_tier_upload("dropped_queue_full")
        return False


def queue_depth() -> int:
    return _s.queue.qsize() if _s.queue is not None else 0


def _content(key: str, path: Path, sha_hex: str, content_type: str | None = None,
             name_kind: str = "sha256") -> Upload:
    return Upload(kind="content", key=key, path=path, sha256=sha_hex, content_type=content_type,
                  name_kind=name_kind)


def _auth(*sig_args) -> dict[str, str]:
    """The authentication fields for one index object.

    Signed when XHC_TIER2_INDEX_KEY is set. Otherwise written anyway and MARKED
    unsigned in the object, so the reader (app/tierrestore.py) never has to
    infer it from an absent field. A restore refuses an unsigned entry unless
    XHC_TIER2_RESTORE_UNSIGNED is on. Setting the key from the start keeps
    everything restorable under the default: an entry written unsigned is
    never re-signed later (index objects are immutable and skipped when they
    already exist).
    """
    if cfg().index_key:
        return {"auth": AUTH_SIGNED, "sig": index_sig(*sig_args)}
    return {"auth": AUTH_UNSIGNED}


def _hf_commit_index(repo_type: str, repo_id: str, commit: str, path: str, etag: str,
                     size: int) -> Upload:
    host, repo = hf_host(), f"{repo_type}s/{repo_id}"
    auth = _auth("hf-commit", host, repo, commit, path, etag, size)
    body = s3client.to_json({"etag": etag, "size": size, "version": INDEX_VERSION, **auth})
    return Upload(kind="index", key=hf_commit_index_key(repo_type, repo_id, commit, path),
                  body=body, content_type="application/json", signed="sig" in auth)


def _hf_ref_index(repo_type: str, repo_id: str, ref: str, commit: str,
                  observed_at: float) -> Upload | None:
    if ref == commit:
        return None  # a commit-pinned request observes no ref
    host, repo = hf_host(), f"{repo_type}s/{repo_id}"
    obs = _observed(observed_at)
    auth = _auth("hf-ref", host, repo, ref, "", commit, 0, obs)
    return Upload(
        kind="index", key=hf_ref_index_key(repo_type, repo_id, ref, observed_at, commit),
        metadata={**auth, "observed-at": obs, "version": INDEX_VERSION}, signed="sig" in auth,
    )


def _oci_tag_index(upstream: str, repo: str, tag: str, digest: str,
                   observed_at: float, media: str) -> Upload:
    obs = _observed(observed_at)
    auth = _auth("oci-tag", upstream, repo, tag, "", digest, 0, obs)
    return Upload(
        kind="index", key=oci_tag_index_key(upstream, repo, tag, observed_at, digest),
        metadata={**auth, "observed-at": obs, "media-type": media, "version": INDEX_VERSION},
        signed="sig" in auth,
    )


def enqueue_oci_blob(upstream: str, digest: str, path: Path, size: int | None = None) -> None:
    """After a verified OCI ingest (the os.replace in _write_blob)."""
    if not writable() or (size is not None and size < cfg().min_size):
        return
    enqueue(_content(oci_blob_key(upstream, digest), path, digest.split(":", 1)[1]))


def enqueue_oci_manifest(upstream: str, digest: str, media: str, repo: str | None = None,
                         tag: str | None = None) -> None:
    """After a manifest is stored. Manifests ignore XHC_TIER2_MIN_SIZE: they are
    small by nature and a digest-pinned pull on a fresh disk needs them."""
    if not writable():
        return
    item = _content(oci_manifest_key(upstream, digest), ocistore.manifest_path(upstream, digest),
                    digest.split(":", 1)[1], content_type=media)
    if repo and tag:
        item.then.append(_oci_tag_index(upstream, repo, tag, digest, time.time(), media))
    enqueue(item)


def _hf_job_items(job) -> list[Upload]:
    """What a finished HF job should upload. Runs in a thread (it walks a
    snapshot directory)."""
    t = cfg()
    if not job.result_path:
        return []
    repo_root = Path(settings.cache_dir) / cachefs.repo_folder_name(job.repo_id, job.repo_type)
    snaps = repo_root / "snapshots"
    result = Path(job.result_path)
    try:
        rel = result.relative_to(snaps)
    except ValueError:
        return []
    commit = rel.parts[0]
    if job.kind == "file":
        files = [result]
        since = None
    else:
        files = [Path(d) / f for d, _dirs, fs in os.walk(snaps / commit) for f in fs]
        since = (job.started_at or 0) - 1
    items: list[Upload] = []
    loose: list[Upload] = []
    for f in files:
        try:
            blob = f.resolve()
            st = blob.stat()
        except OSError:
            continue
        path_in_repo = f.relative_to(snaps / commit).as_posix()
        etag = blob.name
        idx = _hf_commit_index(job.repo_type, job.repo_id, commit, path_in_repo, etag, st.st_size)
        fresh = since is None or st.st_mtime >= since
        tier_sourced = (
            (job.kind == "file" and getattr(job, "served_from", None) == "tier")
            or etag in getattr(job, "tier_etags", ())
        )
        kind = contenthash.etag_kind(etag)
        # Git-blob files ignore MIN_SIZE: they are small by nature, and a model
        # restored without its config.json is not a model.
        big_enough = kind == "gitsha1" or st.st_size >= t.min_size
        if kind is not None and fresh and not tier_sourced and big_enough:
            item = _content(hf_blob_key(job.repo_type, job.repo_id, etag), blob, etag,
                            name_kind=kind)
            item.then.append(idx)
            items.append(item)
        else:
            # Content already in the tier, below MIN_SIZE, or of an unknown
            # shape: the mapping is still true, so record it.
            loose.append(idx)
    if getattr(job, "index_restore", None):
        # Restored FROM the index: the ref -> commit mapping this job used is
        # an old observation, not something the Hub said now. Writing it again
        # would stamp it with today's time and hide exactly the staleness a
        # restore has to report. Nothing new was observed, so nothing is said.
        return items + loose
    ref = _hf_ref_index(job.repo_type, job.repo_id, job.revision, commit, time.time())
    rkey = (job.repo_type, job.repo_id, job.revision, commit)
    if ref is not None and rkey not in _s.refs_written:
        _s.refs_written.add(rkey)
        loose.append(ref)
    return items + loose


def observe_ref(repo_type: str, repo_id: str, ref: str, commit: str) -> None:
    """Index what the Hub just said a ref points at, from a repo-info answer.

    Without this a client's own snapshot_download never records its ref at
    all: it asks repo info for `main`, then fetches every file BY COMMIT, and a
    commit-pinned request observes no ref. The files were indexed; the only way
    back to them from `main` was not. One immutable object per new
    (ref, commit) pair per process, like a job's.
    """
    if not writable() or not contenthash.GIT_SHA1_RE.match(commit or ""):
        return
    rkey = (repo_type, repo_id, ref, commit)
    if rkey in _s.refs_written:
        return
    item = _hf_ref_index(repo_type, repo_id, ref, commit, time.time())
    if item is not None and enqueue(item):
        _s.refs_written.add(rkey)


async def after_hf_job(job) -> None:
    """Write-back trigger for HF. Called only for a job that reached `done`."""
    if not writable() or job.state != "done":
        return
    try:
        for item in await asyncio.to_thread(_hf_job_items, job):
            enqueue(item)
    except Exception:
        log.exception("tier write-back could not be scheduled for job %s", job.id)


async def _retry(make, what: str):
    last: BaseException | None = None
    for attempt in range(len(BACKOFF_S) + 1):
        try:
            return await make()
        except RETRYABLE as exc:
            last = exc
            if attempt == len(BACKOFF_S):
                break
            log.warning("tier %s failed (%s); retrying in %ss", what, exc, BACKOFF_S[attempt])
            await asyncio.sleep(BACKOFF_S[attempt])
    raise last


def _read_exact(fh, n: int) -> bytes:
    return fh.read(n)


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _name_hex(name: str, data: bytes) -> str:
    """What `data` hashes to under the rule its NAME uses (a git blob id here)."""
    h = contenthash.hasher_for(name, len(data))
    h.update(data)
    return h.hexdigest()


async def _exists(key: str) -> bool | None:
    r = await _retry(lambda: _s.client.head(key), f"HEAD {key}")
    if r.status_code == 200:
        return True
    if r.status_code == 404:
        return False
    log.warning("tier HEAD %s returned %s", key, r.status_code)
    return None


async def _upload_content(item: Upload) -> str:
    """One read of every byte, hashed in the same pass, then sent.

    Single PUT (size <= part size): the file is read once into memory and
    hashed once. A mismatch against the NAME refuses the upload. The name is
    also sent as x-amz-content-sha256, so a SigV4 store checks the body too.

    Multipart: each part is read once, folded into the whole-object hash, and
    sent from memory (a retry re-sends the buffer, never re-reads the file).
    CompleteMultipartUpload is only called once the whole-object hash has
    matched; on a mismatch the upload is aborted and no object appears.

    A git-blob name (name_kind "gitsha1") is checked with contenthash's rule
    instead. Its single PUT also computes the body's sha256 from the same
    in-memory bytes, because SigV4's payload hash is a sha256 whatever the
    object is named by; the file is still read once.
    """
    t = cfg()
    path = item.path
    if path is None or not path.exists():
        return "skipped_evicted"
    exists = await _exists(item.key)
    if exists:
        return "skipped_exists"
    if exists is None:
        return "failed"
    try:
        size = path.stat().st_size
        fh = open(path, "rb")  # noqa: SIM115 - closed in the finally below
    except OSError:
        return "skipped_evicted"
    try:
        if size <= t.part_size:
            data = await asyncio.to_thread(_read_exact, fh, size + 1)
            if item.name_kind == "sha256":
                got = payload_sha = await asyncio.to_thread(_sha256_hex, data)
            else:
                got = await asyncio.to_thread(_name_hex, item.sha256, data)
                payload_sha = await asyncio.to_thread(_sha256_hex, data)
            if got != item.sha256:
                log.error("TIER UPLOAD REFUSED: %s hashes to %s, not its name %s. "
                          "Local bytes changed after ingest.", path, got, item.sha256)
                return "verify_mismatch"
            r = await _retry(
                lambda: _s.client.put(item.key, data, sha256_hex=payload_sha,
                                      checksum_header=t.checksum_header,
                                      content_type=item.content_type),
                f"PUT {item.key}",
            )
            if r.status_code != 200:
                log.warning("tier PUT %s refused: %s", item.key, s3client.describe(r))
                return "failed"
            metrics.record_tier_bytes(written=len(data))
            return "ok"

        upload_id = await _retry(
            lambda: _s.client.create_multipart(item.key, item.content_type),
            f"CreateMultipartUpload {item.key}",
        )
        completed = False
        try:
            h = (hashlib.sha256() if item.name_kind == "sha256"
                 else contenthash.hasher_for(item.sha256, size))
            parts: list[str] = []
            number = 1
            while True:
                buf = await asyncio.to_thread(_read_exact, fh, t.part_size)
                if not buf:
                    break
                await asyncio.to_thread(h.update, buf)
                n = number
                etag = await _retry(
                    lambda b=buf, n=n: _s.client.upload_part(item.key, upload_id, n, b),
                    f"UploadPart {n} {item.key}",
                )
                metrics.record_tier_bytes(written=len(buf))
                parts.append(etag)
                number += 1
            got = h.hexdigest()
            if got != item.sha256:
                log.error("TIER UPLOAD REFUSED: %s hashes to %s, not its name %s. "
                          "Multipart upload aborted; no object was created.",
                          path, got, item.sha256)
                return "verify_mismatch"
            await _retry(lambda: _s.client.complete_multipart(item.key, upload_id, parts),
                         f"CompleteMultipartUpload {item.key}")
            completed = True
            return "ok"
        finally:
            if not completed:
                try:
                    await _s.client.abort_multipart(item.key, upload_id)
                except Exception as exc:  # noqa: BLE001 - best effort; parts are billed
                    log.warning("could not abort multipart upload %s for %s: %s. Its "
                                "parts are billed until an abort-incomplete-multipart "
                                "lifecycle rule removes them.", upload_id, item.key, exc)
    finally:
        fh.close()


async def _put_index(item: Upload) -> None:
    try:
        exists = await _exists(item.key)
        if exists:
            metrics.record_tier_index_write("skipped_exists")
            return
        r = await _retry(
            lambda: _s.client.put(item.key, item.body, content_type=item.content_type,
                                  metadata=item.metadata),
            f"PUT {item.key}",
        )
        if r.status_code == 200:
            metrics.record_tier_index_write("signed" if item.signed else "unsigned")
            metrics.record_tier_bytes(written=len(item.body))
        else:
            metrics.record_tier_index_write("failed")
            log.warning("tier index PUT %s refused: %s", item.key, s3client.describe(r))
    except s3client.TierAuthError as exc:
        metrics.record_tier_index_write("failed")
        _mark_unhealthy(str(exc))
    except (httpx.HTTPError, s3client.TierHTTPError) as exc:
        metrics.record_tier_index_write("failed")
        log.warning("tier index PUT %s failed: %s", item.key, exc)


async def process(item: Upload) -> str | None:
    """Upload one queue item. Returns the content result, or None for an index."""
    if item.kind == "index":
        await _put_index(item)
        return None
    try:
        result = await _upload_content(item)
    except s3client.TierAuthError as exc:
        _mark_unhealthy(str(exc))
        result = "failed"
    except (httpx.HTTPError, s3client.TierHTTPError, OSError) as exc:
        log.warning("tier upload of %s failed: %s", item.key, exc)
        result = "failed"
    metrics.record_tier_upload(result)
    if result == "ok":
        # Keep the status totals live between listings: they are set from a
        # bucket listing at each reconcile (startup, then every interval), and
        # without this a first backfill of an empty bucket read 0 objects and
        # 0 bytes throughout. Listed + uploaded since, not a fresh listing.
        rec = _s.reconcile
        if isinstance(rec, dict) and "tier_objects" in rec:
            try:
                size = item.path.stat().st_size if item.path is not None else 0
            except OSError:
                size = 0
            rec["tier_objects"] += 1
            rec["tier_bytes"] += size
            rec["uploaded_since_listing"] = rec.get("uploaded_since_listing", 0) + 1
    if result in ("ok", "skipped_exists"):
        for idx in item.then:
            await _put_index(idx)
    return result


async def drain() -> None:
    """Process everything queued, inline. Used by tests and by shutdown-free
    callers; the workers do the same thing in the background."""
    q = _ensure_queue()
    while not q.empty():
        item = q.get_nowait()
        try:
            await process(item)
        finally:
            q.task_done()


async def _worker() -> None:
    q = _ensure_queue()
    while True:
        # A cancel swallowed inside an upload (see app/shutdown.py) would send
        # this worker back to q.get(), where nothing will ever wake it.
        shutdown.reraise_if_cancelled()
        item = await q.get()
        try:
            if _s.healthy_event is not None:
                await _s.healthy_event.wait()
            await process(item)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("tier upload worker failed on %s", item.key)
        finally:
            q.task_done()


# ---------------------------------------------------------------------------
# probe
# ---------------------------------------------------------------------------


async def probe() -> dict:
    """PUT then GET v1/_probe/<instance>, and GET a key that must be absent.

    The absent-key GET is the part that catches a missing list permission:
    without it, S3 answers 403 rather than 404 for a missing key, and every tier
    miss would read as an auth failure. The probe deletes nothing -- that would
    need delete permission, which Muninn never asks for.
    """
    t = cfg()
    result: dict = {"at": time.time(), "ok": False}
    payload = secrets.token_bytes(32)
    try:
        r = await _s.client.put(probe_key(), payload, checksum_header=t.checksum_header)
        if r.status_code != 200:
            result["error"] = f"probe PUT returned {s3client.describe(r)}"
            if r.status_code == 400 and t.checksum_header:
                result["error"] += (" -- if the store rejects x-amz-checksum-sha256, set "
                                    "XHC_TIER2_CHECKSUM_HEADER=false")
            return _finish_probe(result)
        r = await _s.client.get_bytes(probe_key())
        if r.status_code != 200 or r.content != payload:
            result["error"] = f"probe GET did not return what was PUT ({r.status_code})"
            return _finish_probe(result)
        absent = probe_key(f".absent-{secrets.token_hex(8)}")
        r = await _s.client.get_bytes(absent)
        if r.status_code == 403:
            result["error"] = ("a key known to be absent returned 403, not 404: the credential "
                               "lacks list permission on the bucket, so every miss would read "
                               "as an auth failure. Grant ListBucket (s3:ListBucket) on the "
                               "prefix.")
            return _finish_probe(result)
        if r.status_code != 404:
            result["error"] = f"a key known to be absent returned {r.status_code}, not 404"
            return _finish_probe(result)
        result["ok"] = True
    except s3client.TierAuthError as exc:
        result["error"] = f"401: the credential is dead ({exc})"
    except httpx.HTTPError as exc:
        result["error"] = f"store unreachable: {type(exc).__name__}: {exc}"
    return _finish_probe(result)


def _finish_probe(result: dict) -> dict:
    _s.probe = result
    if result["ok"]:
        _mark_healthy()
        log.info("tier probe OK: %s (read=%s write=%s mode=%s)", cfg().url, cfg().read,
                 cfg().write, cfg().read_mode)
    else:
        _mark_unhealthy(f"probe failed: {result['error']}")
    return result


# ---------------------------------------------------------------------------
# reconciler
# ---------------------------------------------------------------------------


async def _list_keys(prefix: str) -> dict[str, int]:
    out: dict[str, int] = {}
    async for obj in _s.client.list_prefix(prefix):
        out[obj.key] = obj.size
    return out


def _local_hf(view_repos) -> list[tuple[str, str, Path]]:
    out = []
    for r in view_repos:
        blobs = (Path(settings.cache_dir) / cachefs.repo_folder_name(r.repo_id, r.repo_type)
                 / "blobs")
        try:
            with os.scandir(blobs) as it:
                for e in it:
                    # Both shapes: a sha256 file and a git-blob file.
                    if contenthash.etag_kind(e.name) and e.is_file():
                        out.append((r.repo_type, r.repo_id, Path(e.path)))
        except OSError:
            continue
    return out


def _local_hf_index(view_repos) -> list[tuple]:
    """(repo_type, repo_id, commit, path, etag, size) for every snapshot entry,
    and (repo_type, repo_id, ref, commit, mtime) for every local ref."""
    files, refs = [], []
    for r in view_repos:
        root = Path(settings.cache_dir) / cachefs.repo_folder_name(r.repo_id, r.repo_type)
        snaps = root / "snapshots"
        try:
            commits = [e.name for e in os.scandir(snaps) if e.is_dir()]
        except OSError:
            commits = []
        for commit in commits:
            for d, _dirs, fs in os.walk(snaps / commit):
                for f in fs:
                    p = Path(d) / f
                    try:
                        blob = p.resolve()
                        size = blob.stat().st_size
                    except OSError:
                        continue
                    files.append((r.repo_type, r.repo_id, commit,
                                  p.relative_to(snaps / commit).as_posix(), blob.name, size))
        refs_dir = root / "refs"
        for d, _dirs, fs in os.walk(refs_dir):
            for f in fs:
                p = Path(d) / f
                try:
                    commit = p.read_text().strip()
                    mtime = p.stat().st_mtime
                except OSError:
                    continue
                refs.append((r.repo_type, r.repo_id, p.relative_to(refs_dir).as_posix(),
                             commit, mtime))
    return [files, refs]


def _local_oci() -> list[tuple[str, str, str, Path, str | None]]:
    """(kind, upstream_dirname, digest, path, media) for every local blob and
    manifest. Two shard levels per upstream: bounded by this cache's own tree."""
    out = []
    root = ocistore.root()
    try:
        ups = [e for e in os.scandir(root) if e.is_dir() and not e.name.startswith(".")]
    except OSError:
        return out
    for up in ups:
        for kind in ("blobs", "manifests"):
            base = Path(up.path) / kind / "sha256"
            try:
                shards = [e for e in os.scandir(base) if e.is_dir()]
            except OSError:
                continue
            for sh in shards:
                with os.scandir(sh.path) as it:
                    for e in it:
                        if not _SHA256_RE.match(e.name):
                            continue
                        media = None
                        if kind == "manifests":
                            try:
                                media = json.loads(Path(e.path + ".meta").read_text()).get(
                                    "media_type")
                            except (OSError, ValueError):
                                media = None
                        out.append((kind, up.name, "sha256:" + e.name, Path(e.path), media))
    return out


async def _backfill_oci_tags() -> int:
    """Index every locally held, upstream-observed tag the bucket has no
    observation of. The OCI half of the ref backfill above.

    A pull writes a tag observation only when the mapping it holds MOVES
    (ocicompat._revalidate_tag), so one whose PUT was dropped (queue full, the
    tier unhealthy at the time) was never retried: the next revalidation finds
    the same digest and writes nothing. Any observation of the tag at that
    digest is enough, as for refs. The observation time is when the registry
    was last seen to say so (the tag file's `observed_at`), never now: a
    backfill must not make an old answer look fresh.
    """
    index = await _list_keys(f"{_base()}/index/oci/")
    seen = {(k.rsplit("/", 1)[0], k.rsplit("/", 1)[1].split("-", 1)[-1]) for k in index}
    n = 0
    for e in await asyncio.to_thread(ocistore.iter_observed_tags):
        up, repo, tag, digest = e["upstream"], e["repo"], e["tag"], e["digest"]
        tag_dir = oci_tag_index_key(up, repo, tag, 0, digest).rsplit("/", 1)[0]
        if (tag_dir, digest) in seen:
            continue
        seen.add((tag_dir, digest))
        media = e.get("media_type") or "application/vnd.oci.image.manifest.v1+json"
        n += enqueue(_oci_tag_index(up, repo, tag, digest, float(e["observed_at"]), media))
    return n


async def reconcile() -> dict:
    """Enqueue whatever is held locally and absent from the tier.

    The bucket is the durable record of what was uploaded; there is no state
    file, so a restart loses nothing but time and nothing new can be
    unreadable. Also backfills the index for local snapshots and refs.
    """
    started = time.time()
    summary: dict = {"started_at": started}
    try:
        content = await _list_keys(f"{_base()}/content/")
        summary["tier_objects"] = len(content)
        summary["tier_bytes"] = sum(content.values())
        enq = 0
        view = await cachefs.get_view(force=True)
        for repo_type, repo_id, path in await asyncio.to_thread(_local_hf, view.repos):
            kind = contenthash.etag_kind(path.name)
            key = hf_blob_key(repo_type, repo_id, path.name)
            if key in content:
                continue
            try:
                # Git-blob files are exempt from MIN_SIZE, as at write-back.
                if kind == "sha256" and path.stat().st_size < cfg().min_size:
                    continue
            except OSError:
                continue
            enq += enqueue(_content(key, path, path.name, name_kind=kind))
        if settings.docker_enabled:
            for kind, up, digest, path, media in await asyncio.to_thread(_local_oci):
                key = _oci_sharded(up, kind, digest)
                if key in content:
                    continue
                if kind == "blobs":
                    try:
                        if path.stat().st_size < cfg().min_size:
                            continue
                    except OSError:
                        continue
                enq += enqueue(_content(key, path, digest.split(":", 1)[1],
                                        content_type=media if kind == "manifests" else None))
        summary["content_enqueued"] = enq
        # The index, with or without a key: unsigned entries are marked so.
        index = await _list_keys(f"{_base()}/index/hf/")
        files, refs = await asyncio.to_thread(_local_hf_index, view.repos)
        ienq = 0
        for repo_type, repo_id, commit, path, etag, size in files:
            if hf_commit_index_key(repo_type, repo_id, commit, path) in index:
                continue
            item = _hf_commit_index(repo_type, repo_id, commit, path, etag, size)
            ienq += enqueue(item)
        # A ref observation is "<ref dir>/<observed_at>-<commit>"; any
        # observation of this ref at this commit is enough.
        seen_refs = {
            (k.rsplit("/", 1)[0], k.rsplit("/", 1)[1].split("-", 1)[-1])
            for k in index if "/refs/" in k
        }
        for repo_type, repo_id, ref, commit, mtime in refs:
            ref_dir = hf_ref_index_key(repo_type, repo_id, ref, 0, commit).rsplit("/", 1)[0]
            if (ref_dir, commit) in seen_refs:
                continue
            item = _hf_ref_index(repo_type, repo_id, ref, commit, mtime)
            if item is not None:
                ienq += enqueue(item)
        if settings.docker_enabled:
            ienq += await _backfill_oci_tags()
        summary["index_enqueued"] = ienq
        summary["ok"] = True
    except s3client.TierAuthError as exc:
        _mark_unhealthy(str(exc))
        summary.update(ok=False, error=str(exc))
    except (httpx.HTTPError, s3client.TierHTTPError, OSError) as exc:
        summary.update(ok=False, error=f"{type(exc).__name__}: {exc}")
        log.warning("tier reconcile failed: %s", exc)
    summary["finished_at"] = time.time()
    _s.reconcile = summary
    return summary


# ---------------------------------------------------------------------------
# lifecycle
# ---------------------------------------------------------------------------


async def _loop() -> None:
    t = cfg()
    next_reconcile = 0.0
    while True:
        shutdown.reraise_if_cancelled()
        if not _s.healthy:
            await probe()
            if not _s.healthy:
                shutdown.reraise_if_cancelled()
                await asyncio.sleep(REPROBE_S)
                continue
        if t.write and t.reconcile_interval_s > 0 and time.time() >= next_reconcile:
            await reconcile()
            next_reconcile = time.time() + t.reconcile_interval_s
        # Before sleeping as well as at the top: a cancel swallowed by the
        # probe or the reconcile would otherwise cost a whole interval.
        shutdown.reraise_if_cancelled()
        await asyncio.sleep(min(REPROBE_S, t.reconcile_interval_s or REPROBE_S))


async def start() -> None:
    if not enabled():
        return
    t = cfg()
    if _s.client is None:
        _s.client = build_client()
        _s.owns_client = True
    _s.healthy_event = asyncio.Event()
    if _s.healthy:
        _s.healthy_event.set()
    _ensure_queue()
    if t.write:
        for _ in range(t.upload_concurrency):
            _s.tasks.append(asyncio.create_task(_worker()))
    _s.tasks.append(asyncio.create_task(_loop()))
    log.warning(
        "object-store tier ENABLED at %s (read=%s write=%s read_mode=%s index=%s). "
        "Muninn never deletes from it: it grows without bound until the operator "
        "sets a retention rule, and retention is the operator's cost decision.",
        t.url, t.read, t.write, t.read_mode,
        "signed" if t.index_key else "UNSIGNED (XHC_TIER2_INDEX_KEY unset)",
    )
    if t.read_mode == "stream":
        log.warning("XHC_TIER2_READ_MODE=stream serves tier bytes to Hugging Face "
                    "clients BEFORE they are verified; a mismatch is detected only after "
                    "the last byte, when the client has already accepted it.")
    log.warning("tier restore (serving from the index when the Hub cannot answer): %s",
                restore_mode())
    if t.read and t.restore and t.restore_unsigned:
        log.warning(
            "XHC_TIER2_RESTORE_UNSIGNED=true: UNSIGNED INDEX ENTRIES WILL BE RESTORED. "
            "Anyone who can write to this bucket can choose which commit a ref such as "
            "`main` restores to, and which object a file name resolves to. Content is "
            "still verified against the ETag the entry names, but the entry itself is "
            "unauthenticated. Every unsigned restore is logged.")


async def stop() -> None:
    # Bounded, so that a task which does not finish when cancelled cannot stop
    # the rest of this function running: the discards below are what keep a
    # later start() from inheriting this loop's state.
    await shutdown.cancel_and_wait(_s.tasks, "the tier's upload workers and probe loop")
    _s.tasks.clear()
    if _s.http is not None:
        http, _s.http = _s.http, None
        await shutdown.bounded(http.aclose(), "closing the tier's HTTP client")
    # Everything below is bound to THIS event loop, and a second start() in the
    # same process runs on another. Before this, a restart kept an S3 client
    # wrapping the httpx client closed just above, and upload workers waiting
    # on a queue bound to the dead loop -- they died on their first get() and
    # stop() swallowed it. Under uvicorn there is one start and one stop.
    if _s.owns_client:
        _s.client = None
        _s.healthy = False
        _s.owns_client = False
    _s.healthy_event = None
    if _s.queue is not None:
        # Pending uploads are carried over, not dropped: a fresh queue with the
        # same items, because the old one may be bound to this loop.
        old, _s.queue = _s.queue, None
        fresh = _ensure_queue()
        while not old.empty():
            fresh.put_nowait(old.get_nowait())


def restore_mode() -> str:
    """One line saying whether, and on what trust, the index is restored from."""
    t = cfg()
    if not t.read:
        return "off: XHC_TIER2_READ=false"
    if not t.restore:
        return "off: XHC_TIER2_RESTORE=false"
    if t.restore_unsigned:
        return ("on, signed AND UNSIGNED entries (XHC_TIER2_RESTORE_UNSIGNED=true)"
                if t.index_key else
                "on, UNSIGNED entries only: no XHC_TIER2_INDEX_KEY, so no signature can be "
                "checked (XHC_TIER2_RESTORE_UNSIGNED=true)")
    if t.index_key:
        return "on, signed entries only (verified with XHC_TIER2_INDEX_KEY)"
    return ("off: signed entries are required and XHC_TIER2_INDEX_KEY is unset "
            "(XHC_TIER2_RESTORE_UNSIGNED=true would restore unsigned ones)")


def restore_enabled() -> bool:
    t = cfg()
    return (enabled() and t.read and t.restore
            and bool(t.index_key or t.restore_unsigned))


def status() -> dict:
    if not enabled():
        return {"enabled": False}
    t = cfg()
    from . import tierrestore  # the reader; it imports this module


    return {
        "enabled": True,
        "url": t.url,
        "endpoint": t.endpoint,
        "credentials": t.credentials,
        "read": t.read,
        "write": t.write,
        "read_mode": t.read_mode,
        "index": "signed" if t.index_key else (
            "unsigned: XHC_TIER2_INDEX_KEY is unset. Entries are written and marked "
            "unsigned, and a restore refuses them unless XHC_TIER2_RESTORE_UNSIGNED=true"),
        "restore": {"mode": restore_mode(), "enabled": restore_enabled(),
                    "unsigned_opt_in": t.restore_unsigned, **tierrestore.status()},
        "healthy": _s.healthy,
        "probe": _s.probe,
        "last_error": _s.last_error,
        "queue_depth": queue_depth(),
        "bad_keys": sorted(_s.bad)[:50],
        "reconcile": _s.reconcile,
        "deletes": "never: Muninn does not delete from the tier; retention is the operator's",
    }


def gauges() -> dict[str, float]:
    if not enabled():
        return {}
    g: dict[str, float] = {
        "muninn_tier_healthy": 1 if _s.healthy else 0,
        "muninn_tier_upload_queue_depth": queue_depth(),
    }
    rec = _s.reconcile
    if rec.get("finished_at"):
        g["muninn_tier_last_reconcile_timestamp"] = rec["finished_at"]
    if "tier_objects" in rec:
        g["muninn_tier_objects"] = rec["tier_objects"]
        g["muninn_tier_bytes"] = rec["tier_bytes"]
    return g
