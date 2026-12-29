"""On-demand Virtual-VOD HLS (.m3u8 + 6s MPEG-TS segments) with disk LRU cache, next-segment prewarm, and Cloudflare CDN headers."""
from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import os
import re
import shutil
import time
from pathlib import Path
from typing import Dict

logger = logging.getLogger(__name__)

HLS_SEG_DUR = 6.0
HLS_CACHE_DIR = Path("/tmp/hitler_hls_cache")
HLS_CACHE_MAX_BYTES = 400 * 1024 * 1024  # 400 MiB strict cap so VPS disk never fills up

_SEG_LOCKS: Dict[str, asyncio.Lock] = {}
_PREWARM_INFLIGHT: set[str] = set()
_LAST_PRUNE_TS = 0.0


def _get_lock(key: str) -> asyncio.Lock:
    if len(_SEG_LOCKS) > 4096:
        # Clear unlocked entries
        for k in list(_SEG_LOCKS.keys()):
            if not _SEG_LOCKS[k].locked():
                _SEG_LOCKS.pop(k, None)
    lock = _SEG_LOCKS.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _SEG_LOCKS[key] = lock
    return lock


def _prune_hls_cache() -> None:
    """Keep /tmp/hitler_hls_cache under HLS_CACHE_MAX_BYTES by evicting oldest segments."""
    global _LAST_PRUNE_TS
    now = time.monotonic()
    if now - _LAST_PRUNE_TS < 30.0:
        return
    _LAST_PRUNE_TS = now
    try:
        if not HLS_CACHE_DIR.exists():
            return
        files = []
        total = 0
        for p in HLS_CACHE_DIR.iterdir():
            if not p.is_file():
                continue
            try:
                st = p.stat()
                total += st.st_size
                files.append((st.st_mtime, st.st_size, p))
            except OSError:
                continue
        if total <= HLS_CACHE_MAX_BYTES:
            return
        files.sort(key=lambda x: x[0])
        target = int(HLS_CACHE_MAX_BYTES * 0.72)
        for _, sz, p in files:
            if total <= target:
                break
            try:
                p.unlink(missing_ok=True)
                total -= sz
            except OSError:
                pass
    except Exception:
        pass


def build_hls_playlist(
    short_code: str,
    audio_idx: int,
    duration: float,
    query_str: str = "",
) -> str:
    """Build a complete RFC 8216 VOD .m3u8 playlist with exact full duration for instant 0-100% seeking."""
    dur = max(HLS_SEG_DUR, float(duration or 0.0))
    total_segs = max(1, int(math.ceil(dur / HLS_SEG_DUR)))
    target_dur = int(math.ceil(HLS_SEG_DUR)) + 1
    qs = f"?{query_str.lstrip('?')}" if query_str else ""

    lines = [
        "#EXTM3U",
        "#EXT-X-VERSION:3",
        "#EXT-X-PLAYLIST-TYPE:VOD",
        f"#EXT-X-TARGETDURATION:{target_dur}",
        "#EXT-X-MEDIA-SEQUENCE:0",
    ]
    for idx in range(total_segs):
        start = idx * HLS_SEG_DUR
        seg_len = min(HLS_SEG_DUR, max(0.5, dur - start))
        lines.append(f"#EXTINF:{seg_len:.3f},")
        lines.append(f"seg_{idx}.ts{qs}")
    lines.append("#EXT-X-ENDLIST")
    return "\n".join(lines) + "\n"


def _seg_cache_path(short_code: str, audio_idx: int, seg_idx: int, force_v: int = 0) -> Path:
    HLS_CACHE_DIR.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256(f"{short_code}:a{audio_idx}:fv{force_v}:s{seg_idx}".encode("utf-8")).hexdigest()[:24]
    return HLS_CACHE_DIR / f"{digest}_{seg_idx}.ts"


async def _build_segment_file(
    cache_path: Path,
    src_url: str,
    audio_idx: int,
    seg_idx: int,
    seg_dur: float,
    fdoc: dict | None,
    force_v: int = 0,
) -> bytes | None:
    if not shutil.which("ffmpeg"):
        return None

    tinfo = (fdoc or {}).get("tracks_info") or {}
    vtracks = tinfo.get("video_tracks") or []
    atracks = tinfo.get("audio_tracks") or []
    v0 = (vtracks[0] if vtracks else {}) or {}
    vcodec = str(v0.get("codec_name") or v0.get("codec") or "").lower()
    vpix = str(v0.get("pix_fmt") or "").lower()
    vprof = str(v0.get("profile") or "").lower()

    target_a = max(0, int(audio_idx))
    a0 = (atracks[target_a] if atracks and 0 <= target_a < len(atracks) else {}) or {}
    acodec = str(a0.get("codec_name") or a0.get("codec") or "").lower()
    achannels = int(a0.get("channels") or 0)

    is_h264 = bool(re.match(r"^(h264|avc)", vcodec))
    is_bad_h264 = bool(
        is_h264
        and (any(k in vpix for k in ("10le", "10be", "12le", "444", "422")) or "high 10" in vprof or "4:4:4" in vprof)
    )
    # MPEG-TS + 8-bit H.264 plays universally in hls.js & Safari; transcode HEVC/10-bit/VP9/legacy to 8-bit H.264
    can_copy_video = bool(is_h264 and not is_bad_h264 and force_v == 0)
    can_copy_audio = bool(acodec in ("aac", "mp3") and achannels <= 2)

    start_sec = seg_idx * HLS_SEG_DUR
    cmd = [
        "ffmpeg", "-y", "-nostdin", "-loglevel", "error",
        "-probesize", "262144" if seg_idx > 0 else "524288",
        "-analyzeduration", "300000" if seg_idx > 0 else "600000",
        "-fflags", "+genpts+discardcorrupt+fastseek",
        "-seekable", "1",
        "-reconnect", "1", "-reconnect_streamed", "1",
    ]
    if start_sec > 0.0:
        cmd += ["-noaccurate_seek", "-ss", f"{start_sec:.3f}"]
    cmd += [
        "-i", src_url,
        "-t", f"{max(1.0, seg_dur):.3f}",
        "-map", "0:v:0?",
        "-map", f"0:a:{target_a}?",
    ]

    if can_copy_video:
        cmd += ["-c:v", "copy", "-bsf:v", "h264_mp4toannexb"]
    else:
        cmd += [
            "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
            "-crf", "23", "-pix_fmt", "yuv420p", "-profile:v", "high", "-level:v", "4.0",
            "-g", "48", "-sc_threshold", "0",
            "-vf", "scale='min(1280,iw)':-2",
        ]

    if can_copy_audio:
        cmd += ["-c:a", "copy"]
    else:
        cmd += ["-c:a", "aac", "-profile:a", "aac_low", "-b:a", "160k", "-ac", "2", "-ar", "48000"]

    tmp_path = cache_path.with_suffix(".tmp.ts")
    cmd += [
        "-output_ts_offset", f"{start_sec:.3f}",
        "-muxdelay", "0", "-muxpreload", "0",
        "-max_muxing_queue_size", "2048",
        "-f", "mpegts",
        str(tmp_path),
    ]

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        _, stderr = await asyncio.wait_for(proc.communicate(), timeout=45.0)
    except asyncio.TimeoutError:
        try:
            proc.kill()
            await proc.wait()
        except Exception:
            pass
        tmp_path.unlink(missing_ok=True)
        return None

    if proc.returncode != 0 or not tmp_path.exists() or tmp_path.stat().st_size < 188:
        err_msg = (stderr or b"").decode("utf-8", errors="replace").strip()
        if err_msg:
            logger.warning("HLS seg build failed (%s): %s", cache_path.name, err_msg[:220])
        tmp_path.unlink(missing_ok=True)
        return None

    os.replace(tmp_path, cache_path)
    _prune_hls_cache()
    return cache_path.read_bytes()


async def get_or_build_hls_segment(
    short_code: str,
    audio_idx: int,
    seg_idx: int,
    total_duration: float,
    src_url: str,
    fdoc: dict | None,
    force_v: int = 0,
    prewarm_next: bool = True,
) -> bytes | None:
    """Return cached 6s MPEG-TS segment or build on-demand with single-flight locking and next-2-segment prewarm."""
    cache_path = _seg_cache_path(short_code, audio_idx, seg_idx, force_v=force_v)
    if cache_path.exists() and cache_path.stat().st_size >= 188:
        try:
            os.utime(cache_path, None)
        except OSError:
            pass
        data = cache_path.read_bytes()
    else:
        key = cache_path.name
        lock = _get_lock(key)
        async with lock:
            if cache_path.exists() and cache_path.stat().st_size >= 188:
                data = cache_path.read_bytes()
            else:
                start = seg_idx * HLS_SEG_DUR
                seg_dur = min(HLS_SEG_DUR, max(1.0, float(total_duration or HLS_SEG_DUR) - start))
                data = await _build_segment_file(
                    cache_path=cache_path,
                    src_url=src_url,
                    audio_idx=audio_idx,
                    seg_idx=seg_idx,
                    seg_dur=seg_dur,
                    fdoc=fdoc,
                    force_v=force_v,
                )

    # Proactive background prewarm of next 2 segments (12s lookahead) for zero-buffer playback
    if data and prewarm_next and total_duration > 0:
        max_segs = int(math.ceil(total_duration / HLS_SEG_DUR))
        for nxt in (seg_idx + 1, seg_idx + 2):
            if nxt >= max_segs:
                break
            nxt_path = _seg_cache_path(short_code, audio_idx, nxt, force_v=force_v)
            nxt_key = nxt_path.name
            if nxt_path.exists() or nxt_key in _PREWARM_INFLIGHT:
                continue
            _PREWARM_INFLIGHT.add(nxt_key)

            async def _bg_build(n_idx: int, n_key: str) -> None:
                try:
                    await get_or_build_hls_segment(
                        short_code=short_code,
                        audio_idx=audio_idx,
                        seg_idx=n_idx,
                        total_duration=total_duration,
                        src_url=src_url,
                        fdoc=fdoc,
                        force_v=force_v,
                        prewarm_next=False,
                    )
                except Exception:
                    pass
                finally:
                    _PREWARM_INFLIGHT.discard(n_key)

            asyncio.create_task(_bg_build(nxt, nxt_key))

    return data
