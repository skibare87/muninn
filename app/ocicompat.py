"""The OCI Distribution surface: `/v2/*`, pull only.

Addressed by path prefix, so no edge node needs configuring:

    docker pull muninn.host/ghcr.io/org/img:1.2.3
    docker pull muninn.host/nginx                  # -> docker.io/library/nginx

Everything that is not `/v2/*` stays Hugging Face and is untouched. This router
must be registered BEFORE hfcompat, whose catch-all would otherwise swallow it.

Pull only, deliberately: a cache that accepts pushes is a registry, with garbage
collection, quota and durability obligations that are a different product.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import uuid
from dataclasses import dataclass, field
from pathlib import Path

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.responses import Response

from . import (
    dockerauth,
    metrics,
    ocigc,
    ocipush,
    ocistore,
    policy,
    registry,
    serving,
    tier,
    tierrestore,
)
from .config import settings

log = logging.getLogger("xhc.oci")

router = APIRouter()

# Single-flight per (upstream, digest). N nodes rolling the same deployment
# should cost exactly one upstream pull per blob -- the same property that makes
# the HF side worth having.
_inflight: dict = {}  # (upstream, digest) -> BlobJob, defined below
_inflight_lock = asyncio.Lock()
_tasks: set[asyncio.Task] = set()

# Single-flight per (upstream, repo, tag) for revalidation, so a herd arriving
# after a TTL expiry causes one upstream check rather than one each.
_tag_locks: dict[tuple[str, str, str], asyncio.Lock] = {}

_API_VERSION = {"Docker-Distribution-API-Version": "registry/2.0"}


def _err(status: int, code: str, message: str, headers: dict | None = None) -> JSONResponse:
    """OCI-shaped error. Clients parse this; a bare string confuses them."""
    h = dict(_API_VERSION)
    h.update(headers or {})
    return JSONResponse(
        {"errors": [{"code": code, "message": message}]}, status_code=status, headers=h
    )


def _unavailable(ref: registry.Ref, up: dict | int | None,
                 reference: str, kind: str) -> JSONResponse:
    """Terminal answer when upstream would not serve and nothing is cached.

    THREE DISTINCT STATES used to render as one 404 MANIFEST_UNKNOWN, and they
    have three different fixes and potentially three different owners:

        upstream 401, no credentials configured  -> docker login on the host
        upstream 401, credentials rejected       -> wrong/expired/unscoped creds
        upstream 404                             -> genuinely not there

    The second only became reachable in v0.6.2. Before that nothing was ever
    sent, so every 401 was the first case.

    STATUS CODES, DECIDED BY MEASUREMENT RATHER THAN BY SEMANTICS:

      404 -> genuinely absent. Correct, and the client can act on it.
      502 -> the CACHE could not authenticate to upstream. Muninn is a gateway
             and did not obtain a valid response from it.
      401 -> RESERVED for Muninn's own client-facing auth (an internal issue). Never used
             for an upstream failure, because "authenticate to the cache" and
             "the cache cannot authenticate upstream" are different actors with
             different fixes.

    THE DOCKER CLI DISCARDS THE BODY AND HEADERS AND PRINTS ONLY THE STATUS, so
    a 404 carrying a perfect explanation is invisible to the person running the
    pull. Measured against docker 29.5.1:

      404 -> "not found"                              <- the status is ERASED
      401 -> "unexpected status ...: 401 Unauthorized"
      502 -> "unexpected status ...: 502 Bad Gateway"
      403 -> "unexpected status ...: 403 Forbidden"

    404 is the only status that hides itself. That is why an auth failure must
    not wear one -- a colleague hit exactly this, read "not found", and went looking
    for a missing image on a registry they could see the image in.

    Their stated objection to 502 -- that it might trigger client retry with
    backoff where 404 fails fast -- was measured and does not occur: 404, 401
    and 502 all fail in ~32ms.

    This never emits a WWW-Authenticate, and upstream's own is deliberately not
    forwarded: it points at a realm Muninn does not proxy, which is a retry loop
    with no exit, and after an internal issue it would be indistinguishable from Muninn's
    own challenge. An error is a routing instruction for whoever reads it next
    (a colleague, an internal issue).

    Only reached with nothing cached. The fail-open path is untouched: while a
    copy is held, an upstream 401 or 404 still serves it, because losing it the
    moment upstream stops answering is the irreversible loss orphan retention
    exists to prevent.
    """
    unknown = "MANIFEST_UNKNOWN" if kind == "manifest" else "BLOB_UNKNOWN"
    if isinstance(up, dict):
        upstream_status = up.get("status")
        authenticated = bool(up.get("authenticated"))
        token_state = up.get("token")
    else:
        upstream_status, authenticated, token_state = up, False, None
    # A NON-401 IS NOT AUTOMATICALLY "NOT FOUND". Every upstream status used to
    # render as 404 here, which is the answer most likely to STOP someone
    # looking -- and it is wrong for most of them.
    #
    # The one that bit: a registry answering 400 MANIFEST_INVALID to a content
    # negotiation it could not satisfy. The client was told the image does not
    # exist when the REQUEST was the problem, and a reader reasonably concluded
    # "the manifest endpoint refuses a tag the listing advertises".
    #
    # 400 is an answer about the REQUEST. 404 is an answer about the RESOURCE.
    # Neither is "the cache is broken". Pass the upstream's own status through
    # where it means something to the caller, and reserve 502 for the cases
    # where this cache genuinely could not get an answer.
    if upstream_status in (400, 406):
        return _err(upstream_status, "MANIFEST_INVALID",
                    f"{ref.upstream} rejected the request for {reference}: it could not "
                    "satisfy the Accept types offered. This is a content-negotiation "
                    "failure, not a missing image.",
                    {"x-xhc-upstream-status": str(upstream_status),
                     "x-xhc-upstream-auth": "n/a"})
    if upstream_status == 429:
        return _err(429, "TOOMANYREQUESTS",
                    f"{ref.upstream} is rate-limiting this cache for {reference}",
                    {"x-xhc-upstream-status": "429", "x-xhc-upstream-auth": "n/a"})
    if upstream_status is not None and upstream_status >= 500:
        return _err(502, "UNAVAILABLE",
                    f"{ref.upstream} returned {upstream_status} for {reference}",
                    {"x-xhc-upstream-status": str(upstream_status),
                     "x-xhc-upstream-auth": "n/a"})
    # NO ANSWER AT ALL is a gateway failure, not an absence. It used to fall
    # through to the 404 below, so a registry outage with nothing cached (and,
    # since the tier restores tags, nothing restorable) printed "not found" --
    # the one status the docker CLI erases, on the one failure that is not
    # about the image.
    if upstream_status is None:
        return _err(502, "UNAVAILABLE",
                    f"could not get an answer from {ref.upstream} for {reference}, and "
                    "this cache holds no copy it may serve",
                    {"x-xhc-upstream-status": "none", "x-xhc-upstream-auth": "n/a"})
    if upstream_status != 401:
        return _err(404, unknown, f"{kind} {reference} not available",
                    {"x-xhc-upstream-status": str(upstream_status or "none"),
                     "x-xhc-upstream-auth": "n/a"})

    configured = registry.has_credentials(ref.upstream)

    # THE CACHE COULD NOT OBTAIN ITS OWN CREDENTIAL. A token provider (the
    # metadata server, a service-account token endpoint) did not answer or
    # refused, so nothing was presented upstream at all. That is neither
    # "not found" nor "your credentials were rejected", and saying either
    # sends the reader to the wrong place: this is the cache host's identity.
    if token_state == "credential":
        provider = (up.get("credential_provider") if isinstance(up, dict) else None) or "provider"
        metrics.record_docker("UPSTREAM_AUTH", kind)
        return _err(502, "UNAVAILABLE",
                    f"this cache could not obtain its credential for {ref.upstream}: the "
                    f"{provider} credential provider failed (see the cache's log). "
                    f"Nothing was presented to {ref.upstream}; this is not a missing "
                    "image and not a rejected login.",
                    {"x-xhc-upstream-status": "401",
                     "x-xhc-upstream-auth": "credential-provider-failed"})

    # A 401 AFTER WE SUCCESSFULLY AUTHENTICATED IS AN ANSWER, NOT A GATEWAY
    # FAILURE, and with no credentials configured it is the ordinary way a
    # registry says "no such repository".
    #
    # Docker Hub and ghcr refuse to leak existence: they issue a valid
    # anonymous token for a repo that does not exist, then answer 401 to the
    # request carrying it. So "typo'd image name" and "private repo you cannot
    # see" are THE SAME RESPONSE from upstream, and neither is a fault of the
    # cache or the registry.
    #
    # Rendering that as 502 was actively misleading. The most common mistake a
    # user makes is mistyping an image name, and 502 Bad Gateway tells them the
    # infrastructure is broken -- so they go and check whether the cache is up,
    # whether the host is up, whether Docker Hub is having an incident. The one
    # thing it does not say is "look at what you typed". An error is a routing
    # instruction for whoever reads it next, and this one routed every typo into
    # an infrastructure investigation. Found by an operator whose controls also
    # showed a documented smoke test (a bogus repo name must 404) failing.
    #
    # 502 is kept for the two cases where the CACHE really is the problem:
    # credentials configured and refused, or no way to authenticate at all.
    if authenticated and not configured:
        return _err(404, unknown, f"{kind} {reference} not available",
                    {"x-xhc-upstream-status": "401",
                     "x-xhc-upstream-auth": "anonymous-refused",
                     "x-xhc-hint": (f"{ref.upstream} refused an authenticated anonymous "
                                    "request. The repository does not exist, or it is "
                                    "private and this cache holds no credentials for "
                                    f"{ref.upstream}.")})

    # THE SAME DISTINCTION, ONE LAYER DOWN. Registries differ in WHERE they
    # refuse, and the fix above only covered one of the two places.
    #
    #   Docker Hub  issues a valid anonymous token for a repo that does not
    #               exist, then 401s the request carrying it -> handled above.
    #   ghcr        refuses at the TOKEN ENDPOINT with 403, so we never
    #               authenticate at all and the branch above cannot fire.
    #
    # Measured: ghcr's token endpoint returns 403 for a nonexistent repo and 200
    # for a real public one; Docker Hub returns 200 for both. Same user error,
    # same user-visible failure, and before this the second one still rendered
    # as 502 -- so a mistyped image name accused the infrastructure depending on
    # which registry it was mistyped against.
    #
    # A 401/403 FROM THE AUTH SERVICE IS AN ANSWER. It understood the request
    # and refused this scope. With no credentials held that is indistinguishable
    # from "no such repository", which is the honest thing to tell the caller.
    if token_state == "declined" and not configured:
        return _err(404, unknown, f"{kind} {reference} not available",
                    {"x-xhc-upstream-status": "401",
                     "x-xhc-upstream-auth": "anonymous-refused-at-token",
                     "x-xhc-hint": (f"{ref.upstream}'s token endpoint refused an anonymous "
                                    "request for this repository. It does not exist, or it "
                                    "is private and this cache holds no credentials for "
                                    f"{ref.upstream}.")})

    # No answer at all from the auth service. This is what 502 is FOR, and
    # keeping it distinct is what stops the change above from hiding outages:
    # a token endpoint returning 500 must never render as "you typed it wrong".
    if token_state == "unreachable":
        metrics.record_docker("UPSTREAM_AUTH", kind)
        return _err(502, "UNAVAILABLE",
                    f"could not reach {ref.upstream}'s token endpoint to authenticate "
                    f"for {reference}. This is an upstream or network fault rather than "
                    "a missing credential.",
                    {"x-xhc-upstream-status": "401",
                     "x-xhc-upstream-auth": "token-endpoint-unreachable"})

    metrics.record_docker("UPSTREAM_AUTH", kind)
    if configured:
        detail = (f"{ref.upstream} rejected the credentials this cache holds for it. "
                  "They are wrong, expired, or lack scope for this repository. "
                  "Re-authenticate on the cache host.")
        state = "rejected"
    else:
        detail = (f"this cache is not authenticated to {ref.upstream} and holds no "
                  f"copy of {reference}. Run `docker login {ref.upstream}` on the "
                  "cache host and mount its config.json via XHC_REGISTRY_AUTH_FILE. "
                  "Muninn authenticates as itself; it does not forward your "
                  "credentials upstream.")
        state = "unconfigured"
    return _err(502, "UNAVAILABLE", detail,
                {"x-xhc-upstream-status": "401", "x-xhc-upstream-auth": state})


def _denied(reason: str, kind: str) -> JSONResponse:
    metrics.record_docker("DENIED", kind)
    # Deliberately NOT a registry auth error: answering 401 here would send
    # people to `docker login` to fix a policy refusal, which cannot work.
    return _err(403, "DENIED", f"muninn policy: {reason}", {"x-xhc-policy": "denied"})


# ---------------------------------------------------------------------------
# blob ingest
# ---------------------------------------------------------------------------


@dataclass
class BlobJob:
    """Duck-types the fields serving.tail_follow reads off an HF Job -- `state`,
    `error`, `id`, `incomplete_path` -- so the stream-while-caching path is
    shared rather than reimplemented."""

    id: str
    digest: str
    upstream: str
    final_path: Path
    incomplete_path: str | None
    size: int | None = None
    state: str = "pending"
    error: str | None = None
    # Set once the upstream response headers are in (or the attempt has failed),
    # so joiners can read `size` and `failure` without racing the opener.
    opened: asyncio.Event = field(default_factory=asyncio.Event, repr=False)
    failure: UpstreamError | None = None
    done: asyncio.Event = field(default_factory=asyncio.Event, repr=False)
    # The bytes are coming from the object-store tier rather than the upstream.
    tier_source: bool = False


class UpstreamError(Exception):
    def __init__(self, status: int | None, message: str, headers: dict | None = None):
        super().__init__(message)
        self.status = status
        self.message = message
        self.headers = headers or {}


async def _write_blob(job: BlobJob, resp: httpx.Response) -> None:
    """Stream upstream bytes to disk, hashing as they land.

    The digest is checked before the file is committed. Unverified bytes are
    never renamed into place -- a corrupted layer must fail loudly rather than
    be served forever from cache.
    """
    tmp = Path(job.incomplete_path)
    h = hashlib.sha256()
    written = 0
    try:
        tmp.parent.mkdir(parents=True, exist_ok=True)
        with open(tmp, "wb") as fh:
            # Held until close: the GC's stale-partial sweep reads it as "a live
            # download owns this", from any process sharing the directory.
            ocistore.hold_partial(fh)
            async for chunk in resp.aiter_bytes(serving.CHUNK):
                fh.write(chunk)
                h.update(chunk)
                written += len(chunk)
                # Flush so a tail-following client's stat() sees the growth.
                fh.flush()
        got = "sha256:" + h.hexdigest()
        if got != job.digest:
            raise ocistore.DigestMismatch(f"expected {job.digest}, computed {got}")
        job.final_path.parent.mkdir(parents=True, exist_ok=True)
        os.replace(tmp, job.final_path)
        job.size = written
        job.state = "done"
        if job.tier_source:
            metrics.record_tier_verify("verified")
        else:
            metrics.record_docker_bytes(ingested=written)
            # Write-back: only after the digest matched and the rename landed.
            tier.enqueue_oci_blob(job.upstream, job.digest, job.final_path, written)
    except ocistore.DigestMismatch as exc:
        job.state, job.error = "error", str(exc)
        if job.tier_source:
            tier.mark_bad(tier.oci_blob_key(job.upstream, job.digest), str(exc))
        log.error(
            "DIGEST MISMATCH on %s/%s -- discarding %d bytes, refusing to cache: %s",
            job.upstream,
            job.digest,
            written,
            exc,
        )
        tmp.unlink(missing_ok=True)
    except (httpx.HTTPError, OSError) as exc:
        job.state, job.error = "error", str(exc)
        log.warning("blob ingest %s failed: %s", job.digest, exc)
        tmp.unlink(missing_ok=True)
    finally:
        await resp.aclose()
        job.opened.set()
        job.done.set()
        async with _inflight_lock:
            if _inflight.get((job.upstream, job.digest)) is job:
                _inflight.pop((job.upstream, job.digest), None)


def owns_partial(upstream: str, digest: str) -> bool:
    """Whether a download in THIS process owns `digest`'s partial file.

    The single-flight table holds a job from before its partial is opened until
    after it is renamed or removed, so a partial with no entry here belongs to
    no download of ours. Read from the GC's worker thread; a dict membership
    test needs no lock.
    """
    return (upstream, digest) in _inflight


async def _finish(job: BlobJob) -> None:
    job.opened.set()
    job.done.set()
    async with _inflight_lock:
        if _inflight.get((job.upstream, job.digest)) is job:
            _inflight.pop((job.upstream, job.digest), None)


async def _tier_blob_verify_first(ref: registry.Ref, job: BlobJob, resp: httpx.Response) -> None:
    """A blob from the tier under verify-first: hash while it lands, rename on a match.

    NOT _write_blob, for two reasons the spec did not anticipate: the bytes must
    land where no tail-follower looks (job.incomplete_path is None while this
    runs), and a mismatch must FALL THROUGH to the upstream inside the same job
    rather than end it in error, so the client still gets its blob.
    """
    key = tier.oci_blob_key(job.upstream, job.digest)
    tmp = Path(str(job.final_path) + ".tier.incomplete")
    ok = False
    try:
        got, written = await tier.read_into(key, resp, tmp, flush=False)
        if "sha256:" + got == job.digest:
            ok = True
        else:
            tmp.unlink(missing_ok=True)
            tier.mark_bad(key, f"expected {job.digest}, computed sha256:{got}")
    except (httpx.HTTPError, OSError) as exc:
        tmp.unlink(missing_ok=True)
        metrics.record_tier_request("oci", "blob", "error")
        log.warning("tier read of %s failed mid-body (%s); falling through to upstream",
                    key, exc)
    finally:
        await resp.aclose()

    if ok:
        try:
            job.final_path.parent.mkdir(parents=True, exist_ok=True)
            os.replace(tmp, job.final_path)
            job.size = written
            job.state = "done"
            metrics.record_tier_verify("verified")
        except OSError as exc:
            tmp.unlink(missing_ok=True)
            job.state, job.error = "error", str(exc)
        await _finish(job)
        return

    # Fall through to the upstream, still inside this job's single-flight slot.
    job.tier_source = False
    try:
        up = await registry.open_stream(ref, f"blobs/{job.digest}")
    except httpx.HTTPError as exc:
        metrics.record_docker_upstream(ref.upstream, None)
        job.state, job.error = "error", f"upstream unreachable: {exc}"
        await _finish(job)
        return
    metrics.record_docker_upstream(ref.upstream, up.status_code)
    if up.status_code != 200:
        await up.aclose()
        job.state, job.error = "error", f"upstream returned {up.status_code}"
        await _finish(job)
        return
    job.incomplete_path = str(job.final_path) + ".incomplete"
    await _write_blob(job, up)


async def _proxy_blob_uncached(ref: registry.Ref, digest: str,
                               head: bool) -> Response:
    """Stream a blob straight through to the client without caching it.

    Used when the image store has no room. THE ALTERNATIVE IS NOT "cache it
    anyway", it is a failed pull: an ingest into a full filesystem dies
    mid-stream, after the client already has a 2xx, and arrives as a truncated
    body and a digest mismatch with the real cause invisible. There is no
    fallback for the client to take -- its image reference was rewritten to
    point here, so this cache IS its registry.

    So this is the fail-open path that the docker surface never had. The pull
    gets slower; it does not break.
    """
    try:
        resp = await registry.open_stream(ref, f"blobs/{digest}")
    except httpx.HTTPError as exc:
        metrics.record_docker_upstream(ref.upstream, None)
        return _err(502, "UNAVAILABLE", f"upstream unreachable: {exc}")

    metrics.record_docker_upstream(ref.upstream, resp.status_code)
    if resp.status_code != 200:
        status = resp.status_code
        await resp.aclose()
        if status == 404:
            return _err(404, "BLOB_UNKNOWN", f"blob {digest} not found upstream")
        return _unavailable(ref, status, digest, "blob")

    headers = dict(_API_VERSION)
    headers["docker-content-digest"] = digest
    # Say so on the wire. An operator seeing slow pulls needs to be able to tell
    # "the cache is cold" from "the cache cannot write", and those look
    # identical from the client otherwise.
    headers["x-xhc-cache"] = "BYPASS-NO-SPACE"
    size = int(resp.headers.get("content-length") or 0) or None
    if size is not None:
        headers["content-length"] = str(size)

    metrics.record_docker("BYPASS", "blob")
    if head:
        await resp.aclose()
        return Response(content=b"", headers=headers)

    async def _pump():
        try:
            async for chunk in resp.aiter_bytes(serving.CHUNK):
                yield chunk
        finally:
            await resp.aclose()

    # Bytes are NOT counted as served: served/ingested figures describe the
    # cache's own traffic, and counting a passthrough would inflate the
    # amplification ratio with bytes the cache never held.
    return StreamingResponse(_pump(), headers=headers,
                             media_type="application/octet-stream")


async def _ensure_blob(ref: registry.Ref, digest: str) -> BlobJob:
    """Start (or join) an ingest for this blob.

    The in-flight slot is claimed BEFORE the upstream request is opened. That
    ordering is the whole point: claiming it afterwards means N concurrent cold
    clients each open their own upstream request and then discard all but one,
    which is invisible in the bytes transferred but multiplies the REQUEST count
    by the size of the herd -- and Docker Hub rate-limits on requests. Measured
    against docker.io before the fix: 8 concurrent pulls, 8 upstream requests.

    The opener inspects `Content-Length` for the size policy before any body
    bytes move; opening and closing a response transfers headers only.
    """
    key = (ref.upstream, digest)
    async with _inflight_lock:
        existing = _inflight.get(key)
        if existing is not None:
            joiner = existing
        else:
            joiner = None
            final = ocistore.blob_path(ref.upstream, digest)
            job = BlobJob(
                id=uuid.uuid4().hex[:12],
                digest=digest,
                upstream=ref.upstream,
                final_path=final,
                incomplete_path=str(final) + ".incomplete",
            )
            _inflight[key] = job

    if joiner is not None:
        # Wait for the opener to learn the size, or to fail; either way the
        # answer we give this client must match the one the opener got.
        await joiner.opened.wait()
        if joiner.failure is not None:
            raise joiner.failure
        return joiner

    async def _abandon(failure: UpstreamError) -> None:
        job.failure = failure
        job.state = "error"
        job.error = failure.message
        async with _inflight_lock:
            _inflight.pop(key, None)
        job.opened.set()
        job.done.set()

    # The object-store tier, before the upstream and inside the claimed slot,
    # so a herd still costs one read of either.
    if tier.enabled():
        tresp = await tier.open_read(tier.oci_blob_key(ref.upstream, digest), "oci", "blob")
        if tresp is not None:
            size = int(tresp.headers.get("content-length") or 0) or None
            verdict = policy.check_blob_size(size)
            if not verdict.allowed:
                await tresp.aclose()
                await _abandon(UpstreamError(None, verdict.reason, {"x-xhc-policy": "denied"}))
                raise job.failure
            job.size = size
            job.state = "running"
            job.tier_source = True
            if settings.tier.read_mode == "stream":
                # Followers tail the .incomplete file as it lands. Docker checks
                # the digest of what it receives, so a bad object fails the pull
                # rather than being accepted; the key is then marked bad and the
                # client's retry goes upstream.
                job.opened.set()
                task = asyncio.create_task(_write_blob(job, tresp))
            else:
                job.incomplete_path = None
                job.opened.set()
                task = asyncio.create_task(_tier_blob_verify_first(ref, job, tresp))
            _tasks.add(task)
            task.add_done_callback(_tasks.discard)
            return job

    try:
        resp = await registry.open_stream(ref, f"blobs/{digest}")
    except httpx.HTTPError as exc:
        metrics.record_docker_upstream(ref.upstream, None)
        await _abandon(UpstreamError(None, f"upstream unreachable: {exc}"))
        raise job.failure from exc

    metrics.record_docker_upstream(ref.upstream, resp.status_code)
    if resp.status_code != 200:
        # Deliberately NOT forwarding upstream's www-authenticate. It invites the
        # client to authenticate against a realm Muninn does not proxy and cannot
        # satisfy -- a retry loop with no exit -- and once Muninn has client-facing
        # auth of its own (an internal issue) a forwarded challenge is indistinguishable from
        # Muninn's own. The diagnosis goes in headers a human reads instead.
        hdrs = {}
        await resp.aclose()
        await _abandon(
            UpstreamError(resp.status_code, f"upstream returned {resp.status_code}", hdrs)
        )
        raise job.failure

    size = int(resp.headers.get("content-length") or 0) or None
    verdict = policy.check_blob_size(size)
    if not verdict.allowed:
        await resp.aclose()
        await _abandon(UpstreamError(None, verdict.reason, {"x-xhc-policy": "denied"}))
        raise job.failure

    job.size = size
    job.state = "running"
    job.opened.set()
    task = asyncio.create_task(_write_blob(job, resp))
    # asyncio holds only a weak reference to tasks; without a strong ref an
    # in-flight ingest that clients are streaming from can be collected.
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)
    return job


# ---------------------------------------------------------------------------
# routes
# ---------------------------------------------------------------------------


@router.get("/v2/", include_in_schema=False)
@router.get("/v2", include_in_schema=False)
async def v2_root() -> Response:
    """Answered locally: it is not repo-scoped, so there is no upstream to
    forward it to and no way to pick one."""
    return JSONResponse({}, headers=dict(_API_VERSION))


def _accept_header(request: Request) -> str | None:
    """Every Accept value the client sent, joined into one header.

    HTTP allows a repeated header, and `Headers.get()` returns only the FIRST
    occurrence -- so reading it that way silently discards the rest.

    regctl sends SEVEN separate `Accept:` lines (both OCI types, four docker
    types, and the OCI artifact type). Reading only the first forwarded
    `application/vnd.oci.image.index.v1+json` alone, and a registry holding a
    DOCKER manifest list then has nothing acceptable to return. nvcr answers
    that with `400 MANIFEST_INVALID: Schema 2 manifest not supported by client`
    -- a content-negotiation refusal that was entirely of this cache's making.

    Measured: regctl direct to that registry sends all seven and gets 200;
    through the cache it got 404. curl and docker send ONE comma-joined Accept
    line, which is why every hand-run probe worked and only regctl failed.

    A dropped Accept value is invisible from both ends -- the client sees a
    plausible answer about the image, and the registry sees a request that
    genuinely does not accept what it holds.
    """
    values = [v for v in request.headers.getlist("accept") if v.strip()]
    if not values:
        return None
    return ", ".join(values)


def _key_id(request: Request) -> str | None:
    """The key that authenticated this request, or None when authz is off.

    PATCH and PUT on an upload session cannot re-run _resolve_or_error: the
    repository they write to comes from the SESSION, not from their own path,
    so authorising the path would authorise the wrong thing. Binding the
    session to its opener is what covers them instead.
    """
    key = getattr(request.state, "authz_key", None)
    return key.key_id if key is not None else None


def _resolve_or_error(name: str, request: Request, operation: str = "pull"):
    """Resolve a reference AND authorise the operation on it.

    THE TWO ARE COUPLED ON PURPOSE. Every /v2 route that names a repository has to
    resolve it, so putting the authorisation check here means a route cannot skip
    authorisation without also failing to resolve -- which fails loudly and
    immediately rather than silently granting. A separate `authorize()` call that
    each route must remember is a fail-open waiting for one distracted edit.

    `request` is REQUIRED. It used to be optional, and the docstring said a
    missing request would be refused -- while the code skipped authorisation
    entirely when it was None. No caller ever omitted it, so nothing was open,
    but the claim and the code disagreed about the fail-closed direction. There
    is now no way to call this without the request that authorisation needs.
    """
    try:
        ref = registry.resolve(name)
    except registry.ResolveError as exc:
        return None, _err(400, "NAME_INVALID", str(exc))
    denied = dockerauth.authorize(request, operation, f"{ref.upstream}/{ref.repo}")
    if denied is not None:
        return None, denied
    return ref, None


def _error_code(r) -> str | None:
    """The first OCI error code in a registry's error body, or None.

    {"errors": [{"code": "MANIFEST_UNKNOWN", ...}]} is the spec's shape. Any
    other body -- empty, HTML from a proxy, JSON of another shape -- has no
    code, and the restore rule treats a 404 without one as not a deletion.
    """
    try:
        doc = json.loads(r.content or b"")
        code = doc["errors"][0]["code"]
    except (ValueError, KeyError, IndexError, TypeError, AttributeError):
        return None
    return code if isinstance(code, str) else None


async def _revalidate_tag(
    ref: registry.Ref,
    tag: str,
    accept: str | None,
    accept_fp: str,
    out: dict | None = None,
):
    """Fetch the current tag->digest mapping, storing the manifest if it moved.

    Fails OPEN: unreachable, rate-limited, 401 or 404 upstream all mean keep
    serving the digest we hold. That is required for orphan retention -- a tag
    deleted upstream 404s permanently and correctly, and losing the cached copy
    at that moment is exactly the irreversible loss the retention policy exists
    to prevent.
    """
    try:
        r = await registry.get(ref, f"manifests/{tag}", {"accept": accept or "*/*"},
                               out=out)
    except httpx.HTTPError as exc:
        metrics.record_docker_upstream(ref.upstream, None)
        if out is not None:
            # Only a transport failure is "the registry did not answer"; a
            # protocol or decoding error is a response this cache could not use.
            out["transport"] = isinstance(exc, httpx.TransportError)
        log.info("tag revalidation failed for %s:%s (%s) -- serving cached", ref.key, tag, exc)
        return None
    metrics.record_docker_upstream(ref.upstream, r.status_code)
    if out is not None:
        out["status"] = r.status_code
        if r.status_code != 200:
            out["error_code"] = _error_code(r)
    if r.status_code != 200:
        log.info(
            "tag revalidation got %s for %s:%s -- serving cached if held",
            r.status_code,
            ref.key,
            tag,
        )
        return None
    body = r.content
    media = r.headers.get("content-type") or "application/vnd.oci.image.manifest.v1+json"
    digest = r.headers.get("docker-content-digest") or ocistore.compute_digest(body)
    held_before = ocistore.manifest_path(ref.upstream, digest).is_file()
    prior = (
        None if accept_fp == "immutable"
        else ocistore.read_tag(ref.upstream, ref.repo, tag, accept_fp)
    )
    try:
        ocistore.store_manifest(ref.upstream, digest, body, media)
    except ocistore.DigestMismatch as exc:
        log.error("manifest digest mismatch from %s for %s:%s: %s", ref.upstream, ref.key, tag, exc)
        return None
    ocistore.write_tag(ref.upstream, ref.repo, tag, accept_fp, digest, media, observed=True)
    if tier.writable():
        # A tag observation is written to the index only when the mapping this
        # cache holds CHANGES (or is new): one object per revalidation would be
        # one per TTL per tag, forever.
        moved = accept_fp != "immutable" and (prior is None or prior.get("digest") != digest)
        if moved or not held_before:
            tier.enqueue_oci_manifest(ref.upstream, digest, media,
                                      ref.repo if moved else None, tag if moved else None)
    return ocistore.StoredManifest(body=body, media_type=media, digest=digest)


def _manifest_response(m: ocistore.StoredManifest, head: bool) -> Response:
    headers = dict(_API_VERSION)
    headers["docker-content-digest"] = m.digest
    headers["content-length"] = str(len(m.body))
    headers["etag"] = f'"{m.digest}"'
    # HEAD must return identical headers with no body, so content-length is set
    # explicitly rather than derived from what we send.
    return Response(
        content=b"" if head else m.body,
        media_type=m.media_type,
        headers=headers,
    )


@router.api_route("/v2/{name:path}/manifests/{reference}", methods=["GET", "HEAD"])
async def manifests(name: str, reference: str, request: Request) -> Response:
    if not settings.docker_enabled:
        return _err(404, "UNSUPPORTED", "docker/OCI caching is disabled")
    ref, err = _resolve_or_error(name, request, "pull")
    if err:
        return err
    head = request.method == "HEAD"
    accept = _accept_header(request)

    verdict = policy.check_docker(ref.upstream, ref.repo)
    enforce_on_hit = policy.docker_enforced_on_hits()
    if not verdict.allowed and enforce_on_hit:
        return _denied(verdict.reason, "manifest")

    # Carries the upstream status out of _revalidate_tag, which otherwise
    # returns a bare None for every non-200 and discards WHY. Bound here rather
    # than at either call site so the terminal answer at the end of the function
    # cannot read an unbound name on a path that never revalidated.
    up: dict = {}

    # A digest reference is immutable: never revalidated, at zero cost.
    if ocistore.DIGEST_RE.match(reference):
        held = ocistore.load_manifest(ref.upstream, reference)
        if held is not None:
            metrics.record_docker("HIT", "manifest")
            return _manifest_response(held, head)
        if not verdict.allowed:
            return _denied(verdict.reason, "manifest")
        if tier.enabled():
            got = await tier.read_oci_manifest(ref.upstream, reference)
            if got is not None:
                body, media = got
                ocistore.store_manifest(ref.upstream, reference, body, media)
                metrics.record_docker("MISS", "manifest")
                resp = _manifest_response(
                    ocistore.StoredManifest(body=body, media_type=media, digest=reference), head
                )
                resp.headers["x-xhc-cache"] = "TIER-HIT"
                return resp
        fetched = await _revalidate_tag(ref, reference, accept, "immutable", up)
        if fetched is None:
            return _unavailable(ref, up, reference, "manifest")
        metrics.record_docker("MISS", "manifest")
        return _manifest_response(fetched, head)

    accept_fp = ocistore.accept_fingerprint(accept)
    entry = ocistore.read_tag(ref.upstream, ref.repo, reference, accept_fp)
    if entry is None:
        # Exact fingerprint miss: fall back to any mapping whose media type this
        # client accepts, rather than going upstream for a manifest we hold.
        entry = ocistore.read_tag_compatible(ref.upstream, ref.repo, reference, accept)

    if entry and ocistore.tag_is_fresh(entry):
        held = ocistore.load_manifest(ref.upstream, entry["digest"])
        if held is not None:
            metrics.record_docker("HIT", "manifest")
            return _manifest_response(held, head)

    if not verdict.allowed and entry is None:
        return _denied(verdict.reason, "manifest")

    lock = _tag_locks.setdefault((ref.upstream, ref.repo, reference), asyncio.Lock())
    async with lock:
        # Another waiter may have refreshed it while we queued.
        entry2 = ocistore.read_tag(ref.upstream, ref.repo, reference, accept_fp)
        if entry2 and ocistore.tag_is_fresh(entry2):
            held = ocistore.load_manifest(ref.upstream, entry2["digest"])
            if held is not None:
                metrics.record_docker("HIT", "manifest")
                return _manifest_response(held, head)
        fresh = await _revalidate_tag(ref, reference, accept, accept_fp, up)

    if fresh is not None:
        metrics.record_docker("MISS", "manifest")
        return _manifest_response(fresh, head)

    # Fail open: upstream would not answer, so serve what we hold.
    if entry:
        held = ocistore.load_manifest(ref.upstream, entry["digest"])
        if held is not None:
            ocistore.touch_tag(ref.upstream, ref.repo, reference, accept_fp)
            # Upstream would not confirm this tag and we are serving a cached
            # copy: mark it so GC treats it as an orphan under `retain`. Deleted
            # tags are common in registry land, and the copy here may be the
            # only one left.
            ocigc.mark_orphan(ref.upstream, ref.repo, reference)
            metrics.record_docker("RETAINED", "manifest")
            return _manifest_response(held, head)

    # Nothing held locally: the tier's index, if the registry's failure is one
    # that restores (tierrestore.trigger_for_registry) -- never a 401, 403 or 429.
    # A restore puts a manifest on local disk, as a miss does, so it is subject
    # to the pull policy as a miss is (the digest path's tier read is too).
    trigger = tierrestore.trigger_for_registry(up) if tier.enabled() else None
    if trigger is not None and not verdict.allowed:
        return _denied(verdict.reason, "manifest")
    if trigger is not None:
        restored = await tierrestore.restore_oci_tag(ref.upstream, ref.repo, reference,
                                                     accept, trigger)
        if restored is not None:
            metrics.record_docker("RESTORED", "manifest")
            resp = _manifest_response(
                ocistore.StoredManifest(body=restored.body, media_type=restored.media_type,
                                        digest=restored.digest), head)
            resp.headers.update(restored.headers)
            return resp
    return _unavailable(ref, up, reference, "manifest")


@router.api_route("/v2/{name:path}/blobs/{digest}", methods=["GET", "HEAD"])
async def blobs(name: str, digest: str, request: Request) -> Response:
    if not settings.docker_enabled:
        return _err(404, "UNSUPPORTED", "docker/OCI caching is disabled")
    if not ocistore.DIGEST_RE.match(digest):
        return _err(400, "DIGEST_INVALID", f"not a sha256 digest: {digest}")
    ref, err = _resolve_or_error(name, request, "pull")
    if err:
        return err

    verdict = policy.check_docker(ref.upstream, ref.repo)
    path = ocistore.blob_path(ref.upstream, digest)
    head = request.method == "HEAD"

    if path.is_file():
        if not verdict.allowed and policy.docker_enforced_on_hits():
            return _denied(verdict.reason, "blob")
        # Answering 200 here is CORRECT in store-forward: the cache holds the
        # bytes and will deliver them. But a client that sees 200 skips the
        # upload, so if this blob arrived from an earlier push whose forward
        # failed, nothing would ever schedule another attempt -- no upload, no
        # enqueue, an empty queue and no error anywhere. Silence that means
        # "nothing was asked", not "nothing went wrong".
        #
        # So: keep the 200 (store-forward is eventually consistent, not
        # immediately consistent) and make sure the delivery it implies is
        # actually scheduled.
        #
        # A blob cached from a PULL is not scheduled here, and this 200 does
        # NOT mean the push target holds it: it was fetched from some
        # repository on that upstream, and registries scope blobs per
        # repository. The client skips the upload on the strength of this
        # answer, so the manifest forward makes it good -- it HEADs every blob
        # the manifest references in the target repository and mounts or
        # uploads any that is missing before the manifest is PUT
        # (ocipush._resolve_dependencies).
        if settings.docker_push_enabled:
            ocipush.ensure_forward(ref, digest)
        size = path.stat().st_size
        metrics.record_docker("HIT", "blob")
        headers = dict(_API_VERSION)
        headers["docker-content-digest"] = digest
        if head:
            headers["content-length"] = str(size)
            headers["accept-ranges"] = "bytes"
            return Response(content=b"", headers=headers)
        metrics.record_docker_bytes(served=size)
        return serving.file_response(path, size, request.headers.get("range"), headers)

    if not verdict.allowed:
        return _denied(verdict.reason, "blob")

    # Checked BEFORE claiming an in-flight slot: an ingest that cannot succeed
    # should never start, and joiners must not queue behind one.
    if not ocistore.has_ingest_room():
        log.warning(
            "image store is below XHC_DOCKER_MIN_FREE -- proxying %s/%s UNCACHED. "
            "Something is consuming this filesystem; eviction will not help, "
            "because this cache is not necessarily what filled it.",
            ref.upstream, digest,
        )
        return await _proxy_blob_uncached(ref, digest, head)

    try:
        job = await _ensure_blob(ref, digest)
    except UpstreamError as exc:
        if exc.headers.get("x-xhc-policy") == "denied":
            return _denied(exc.message, "blob")
        if exc.status == 404:
            return _err(404, "BLOB_UNKNOWN", f"blob {digest} not found upstream")
        if exc.status == 401:
            # Deliberately NOT the anonymous-refused case. A blob is only
            # fetched after its manifest was served, so access to this
            # repository is already established -- a 401 here is a real auth
            # anomaly rather than the registry declining to admit a repo
            # exists. Passing a bare status keeps `authenticated` false.
            return _unavailable(ref, 401, digest, "blob")
        return _err(502, "UNAVAILABLE", exc.message)
    except httpx.HTTPError as exc:
        metrics.record_docker_upstream(ref.upstream, None)
        return _err(502, "UNAVAILABLE", f"upstream unreachable: {exc}")

    if settings.docker_push_enabled and not job.tier_source:
        # This repository answered for this blob: a source a later push to a
        # DIFFERENT repository on the same upstream can mount it from.
        ocipush.note_source(ref, digest)
    size = job.size
    headers = dict(_API_VERSION)
    headers["docker-content-digest"] = digest
    if head:
        if size:
            headers["content-length"] = str(size)
        return Response(content=b"", headers=headers)

    if job.tier_source and settings.tier is not None and settings.tier.read_mode == "verify-first":
        # Nothing is sent until the tier's bytes have hashed to their digest.
        await job.done.wait()
        if job.state != "done":
            return _err(502, "UNAVAILABLE", job.error or "ingest failed")
        size = job.final_path.stat().st_size
        # Still set only if the tier's bytes are what landed; a mismatch fell
        # through to the upstream inside the job.
        headers["x-xhc-cache"] = "TIER-HIT" if job.tier_source else "MISS"
        metrics.record_docker("MISS", "blob")
        metrics.record_docker_bytes(served=size)
        return serving.file_response(job.final_path, size, request.headers.get("range"), headers)
    if job.tier_source:
        headers["x-xhc-cache"] = "TIER-STREAM"

    if size is None:
        # No Content-Length upstream: wait for the ingest rather than guess a
        # length we would then have to lie about.
        await job.done.wait()
        if job.state != "done":
            return _err(502, "UNAVAILABLE", job.error or "ingest failed")
        size = job.final_path.stat().st_size
        metrics.record_docker("MISS", "blob")
        metrics.record_docker_bytes(served=size)
        return serving.file_response(
            job.final_path, size, request.headers.get("range"), headers
        )

    ranges = serving.parse_ranges(request.headers.get("range"), size)
    start, end = (ranges[0] if ranges and len(ranges) == 1 else (0, size - 1))
    status = 206 if ranges and len(ranges) == 1 else 200
    headers["content-length"] = str(end - start + 1)
    headers["accept-ranges"] = "bytes"
    if status == 206:
        headers["content-range"] = f"bytes {start}-{end}/{size}"
    metrics.record_docker("MISS", "blob")
    metrics.record_docker_bytes(served=end - start + 1)
    return StreamingResponse(
        serving.tail_follow(job, job.final_path, size, start, end),
        status_code=status,
        headers=headers,
        media_type="application/octet-stream",
    )


@router.get("/v2/{name:path}/tags/list")
async def tags_list(name: str, request: Request) -> Response:
    if not settings.docker_enabled:
        return _err(404, "UNSUPPORTED", "docker/OCI caching is disabled")
    ref, err = _resolve_or_error(name, request, "pull")
    if err:
        return err
    verdict = policy.check_docker(ref.upstream, ref.repo)
    if not verdict.allowed:
        return _denied(verdict.reason, "tags")
    try:
        r = await registry.get(ref, "tags/list")
    except httpx.HTTPError as exc:
        metrics.record_docker_upstream(ref.upstream, None)
        return _err(502, "UNAVAILABLE", f"upstream unreachable: {exc}")
    metrics.record_docker_upstream(ref.upstream, r.status_code)
    metrics.record_docker("PROXIED", "tags")
    # Proxied, not cached: mutable, rarely on a hot path, and a stale tag list
    # is more confusing than a slow one.
    return Response(
        content=r.content,
        status_code=r.status_code,
        media_type=r.headers.get("content-type", "application/json"),
        headers=dict(_API_VERSION),
    )


@router.get("/v2/{name:path}/referrers/{digest}")
async def referrers(name: str, digest: str, request: Request) -> Response:
    """Proxy the referrers API (attestations, signatures) upstream, uncached.

    Discovered while watching a real `docker pull`: Docker 29 queries this, and
    without a route for it the request fell through to the Hugging Face
    catch-all. It happened to answer 404, which is a legal response, but it was
    right by accident -- an HF handler should never see a `/v2/` request.

    Proxied rather than answered locally so cosign and friends keep working
    through the cache. Not cached: referrers are mutable by nature.
    """
    if not settings.docker_enabled:
        return _err(404, "UNSUPPORTED", "docker/OCI caching is disabled")
    ref, err = _resolve_or_error(name, request, "pull")
    if err:
        return err
    verdict = policy.check_docker(ref.upstream, ref.repo)
    if not verdict.allowed:
        return _denied(verdict.reason, "referrers")
    try:
        r = await registry.get(ref, f"referrers/{digest}")
    except httpx.HTTPError as exc:
        metrics.record_docker_upstream(ref.upstream, None)
        return _err(502, "UNAVAILABLE", f"upstream unreachable: {exc}")
    metrics.record_docker_upstream(ref.upstream, r.status_code)
    metrics.record_docker("PROXIED", "referrers")
    return Response(
        content=r.content,
        status_code=r.status_code,
        media_type=r.headers.get("content-type", "application/json"),
        headers=dict(_API_VERSION),
    )


@router.api_route("/v2/{rest:path}", methods=["GET", "HEAD"], include_in_schema=False)
async def unknown_v2(rest: str) -> Response:
    """Anything else under /v2/ is not a route we serve.

    This exists so NOTHING under /v2/ can reach the Hugging Face catch-all,
    which owns every other path. Registered after the specific routes, so it
    only catches what they did not.
    """
    return _err(404, "NOT_FOUND", f"/v2/{rest} is not a supported registry endpoint")


def _push_disabled() -> JSONResponse:
    return _err(
        405,
        "UNSUPPORTED",
        "push-through is disabled. Set XHC_DOCKER_PUSH=1 to enable it, or push "
        "to the upstream registry directly.",
    )


@router.post("/v2/{name:path}/blobs/uploads/", include_in_schema=False)
async def blob_upload_start(name: str, request: Request) -> Response:
    """Begin an upload session, or reject a cross-repo mount.

    A mount asks the registry to link a blob it already holds from another
    repository. Muninn cannot honour that meaningfully -- the blob may not be
    upstream at all yet -- so it declines by answering 202, which the spec
    defines as "no mount, upload it normally". Declining a mount is not an
    error, and returning one would fail the push.
    """
    if not settings.docker_push_enabled:
        return _push_disabled()
    ref, err = _resolve_or_error(name, request, "push")
    if err:
        return err
    verdict = policy.check_docker(ref.upstream, ref.repo)
    if not verdict.allowed:
        return _denied(verdict.reason, "blob")

    up = ocipush.begin(ref, _key_id(request))
    digest = request.query_params.get("digest")
    if digest:
        # Single-POST monolithic upload: body and digest in one request.
        try:
            await ocipush.append(up, await request.body())
            await ocipush.finalise_blob(up, digest)
        except ocipush.PushError as exc:
            return _err(exc.status, exc.code, exc.message)
        return Response(status_code=201, headers={
            "location": f"/v2/{name}/blobs/{digest}",
            "docker-content-digest": digest, **_API_VERSION})

    return Response(status_code=202, headers={
        "location": f"/v2/{name}/blobs/uploads/{up.uuid}",
        "docker-upload-uuid": up.uuid,
        "range": "0-0", **_API_VERSION})


@router.patch("/v2/{name:path}/blobs/uploads/{uuid}", include_in_schema=False)
async def blob_upload_chunk(name: str, uuid: str, request: Request) -> Response:
    if not settings.docker_push_enabled:
        return _push_disabled()
    try:
        up = ocipush.get(uuid, _key_id(request))
    except ocipush.PushError as exc:
        return _err(exc.status, exc.code, exc.message)
    try:
        async for chunk in request.stream():
            await ocipush.append(up, chunk)
    except ocipush.PushError as exc:
        return _err(exc.status, exc.code, exc.message)
    return Response(status_code=202, headers={
        "location": f"/v2/{name}/blobs/uploads/{uuid}",
        "docker-upload-uuid": uuid,
        "range": f"0-{max(up.offset - 1, 0)}", **_API_VERSION})


@router.put("/v2/{name:path}/blobs/uploads/{uuid}", include_in_schema=False)
async def blob_upload_finish(name: str, uuid: str, request: Request) -> Response:
    """Finalise: verify the digest, then forward and cache."""
    if not settings.docker_push_enabled:
        return _push_disabled()
    digest = request.query_params.get("digest")
    if not digest or not ocistore.DIGEST_RE.match(digest):
        return _err(400, "DIGEST_INVALID", "PUT requires a ?digest=sha256:...")
    try:
        up = ocipush.get(uuid, _key_id(request))
    except ocipush.PushError as exc:
        return _err(exc.status, exc.code, exc.message)
    try:
        async for chunk in request.stream():
            await ocipush.append(up, chunk)
        await ocipush.finalise_blob(up, digest)
    except ocipush.PushError as exc:
        return _err(exc.status, exc.code, exc.message)
    metrics.record_docker("PUSH", "blob")
    return Response(status_code=201, headers={
        "location": f"/v2/{name}/blobs/{digest}",
        "docker-content-digest": digest, **_API_VERSION})


@router.put("/v2/{name:path}/manifests/{reference}", include_in_schema=False)
async def manifest_push(name: str, reference: str, request: Request) -> Response:
    if not settings.docker_push_enabled:
        return _push_disabled()
    ref, err = _resolve_or_error(name, request, "push")
    if err:
        return err
    verdict = policy.check_docker(ref.upstream, ref.repo)
    if not verdict.allowed:
        return _denied(verdict.reason, "manifest")
    body = await request.body()
    media = request.headers.get("content-type") or (
        "application/vnd.oci.image.manifest.v1+json")
    try:
        digest = await ocipush.push_manifest(ref, body, media, reference)
    except ocipush.PushError as exc:
        return _err(exc.status, exc.code, exc.message)
    metrics.record_docker("PUSH", "manifest")
    return Response(status_code=201, headers={
        "location": f"/v2/{name}/manifests/{digest}",
        "docker-content-digest": digest, **_API_VERSION})


@router.api_route(
    "/v2/{rest:path}",
    methods=["POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
    include_in_schema=False,
)
async def unsupported(rest: str) -> Response:
    """Everything push-shaped that is not implemented.

    DELETE stays refused deliberately: removing an upstream tag or manifest is
    a retention decision belonging to whoever owns that registry, not to a
    cache sitting in front of it.
    """
    if not settings.docker_push_enabled:
        # Anything write-shaped that did not match a push route, while push is
        # off. Naming the flag is more useful than describing the verb: the
        # caller's next question is "how do I turn this on", and a message
        # about delete and mount would send them the wrong way.
        return _push_disabled()
    return _err(
        405,
        "UNSUPPORTED",
        "not a supported write. Push is enabled, but delete and cross-repo "
        "mount are not: removing upstream content is a retention decision for "
        "that registry's owner, not for a cache in front of it.",
    )
