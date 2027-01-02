"""
Virtual-VOD HLS Streaming Engine (Real-OTT Architecture: Zero Prewarm, On-Demand Seek, Segmented WebVTT).

Works identically for Telegram watch links and external download links (ext_*):
  - Master playlist:   /api/hls/{short_code}/master.m3u8
  - Video playlist:    /api/hls/{short_code}/video.m3u8
  - Audio playlist:    /api/hls/{short_code}/audio/{a_idx}.m3u8
  - Subtitle playlist: /api/hls/{short_code}/sub/{s_idx}.m3u8
  - Video segment:     /api/hls/{short_code}/v/{seg_idx}.ts
  - Audio segment:     /api/hls/{short_code}/a/{a_idx}/{seg_idx}.ts
  - Subtitle segment:  /api/hls/{short_code}/s/{s_idx}/{seg_idx}.vtt (60s instant HTTP-206 chunks)

Real-OTT Engineering Features:
  - ZERO startup prewarm: never wastes CPU/bandwidth on seg 0..1 when user resumes or seeks
  - Seek-aware prefetch cancellation: seeking immediately cancels stale lookahead tasks
  - Instant VOD duration & scrub-anywhere seek via HTTP 206 Range seek (-ss before -i)
  - Separate video + audio MPEG-TS renditions with exact -output_ts_offset PTS alignment
    and aresample=async=1:first_pts=0 so switching audio tracks is instant & lip-synced
  - 60-second segmented WebVTT subtitles (sub-second load at ANY timestamp on 30+ GB MKVs)
  - Level-4.0-accurate 4K resolution capping for iOS Safari / Apple TV / Smart TV compatibility
  - Language-only track labels (no codec/bitrate/channel clutter)
  - Single-flight segment deduplication (asyncio.Event) + bounded 250 MB / 30 min LRU disk cache
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import math
import os
import re
import shutil
import time
from typing import Any, Optional

logger = logging.getLogger(__name__)

HLS_SEG_DURATION = 4.0       # 4-second fast-start OTT VOD video/audio segments
HLS_SUB_SEG_DURATION = 60.0  # 60-second instant HTTP-206 WebVTT subtitle segments
HLS_CACHE_DIR = "/tmp/hitler_hls_cache"
HLS_CACHE_MAX_BYTES = 250 * 1024 * 1024  # 250 MB bounded LRU cap for VPS cleanliness
HLS_CACHE_TTL_SEC = 1800.0  # 30 minutes

_HLS_SEG_SEM = asyncio.Semaphore(6)
_HLS_SUB_SEM = asyncio.Semaphore(4)
_INFLIGHT: dict[str, asyncio.Event] = {}
_ACTIVE_PREFETCH: dict[str, tuple[int, asyncio.Task]] = {}

_VTT_CUE_LINE_RE = re.compile(
    r"^(?:(\d+):)?(\d{2}):(\d{2})[.,](\d{3})\s*-->\s*(?:(\d+):)?(\d{2}):(\d{2})[.,](\d{3})(.*)$"
)

_ISO_LANG_MAP = {
    "tel": ("Telugu", "te"), "te": ("Telugu", "te"),
    "hin": ("Hindi", "hi"), "hi": ("Hindi", "hi"),
    "tam": ("Tamil", "ta"), "ta": ("Tamil", "ta"),
    "mal": ("Malayalam", "ml"), "ml": ("Malayalam", "ml"),
    "kan": ("Kannada", "kn"), "kn": ("Kannada", "kn"),
    "eng": ("English", "en"), "en": ("English", "en"),
    "jpn": ("Japanese", "ja"), "ja": ("Japanese", "ja"), "jap": ("Japanese", "ja"),
    "kor": ("Korean", "ko"), "ko": ("Korean", "ko"),
    "ben": ("Bengali", "bn"), "bn": ("Bengali", "bn"),
    "mar": ("Marathi", "mr"), "mr": ("Marathi", "mr"),
    "guj": ("Gujarati", "gu"), "gu": ("Gujarati", "gu"),
    "pan": ("Punjabi", "pa"), "pa": ("Punjabi", "pa"),
    "spa": ("Spanish", "es"), "es": ("Spanish", "es"),
    "fre": ("French", "fr"), "fra": ("French", "fr"), "fr": ("French", "fr"),
    "ger": ("German", "de"), "deu": ("German", "de"), "de": ("German", "de"),
    "ita": ("Italian", "it"), "it": ("Italian", "it"),
    "por": ("Portuguese", "pt"), "pt": ("Portuguese", "pt"),
    "rus": ("Russian", "ru"), "ru": ("Russian", "ru"),
    "ara": ("Arabic", "ar"), "ar": ("Arabic", "ar"),
    "chi": ("Chinese", "zh"), "zho": ("Chinese", "zh"), "zh": ("Chinese", "zh"),
    "tur": ("Turkish", "tr"), "tr": ("Turkish", "tr"),
    "tha": ("Thai", "th"), "th": ("Thai", "th"),
    "ind": ("Indonesian", "id"), "id": ("Indonesian", "id"),
    "vie": ("Vietnamese", "vi"), "vi": ("Vietnamese", "vi"),
    "urd": ("Urdu", "ur"), "ur": ("Urdu", "ur"),
    "und": ("Unknown", "und"),
}

_BITMAP_SUB_CODECS = frozenset({
    "hdmv_pgs_subtitle", "pgssub", "dvd_subtitle", "vobsub", "dvb_subtitle", "xsub",
})


def format_lang_label(raw_lang: str, fallback: str) -> tuple[str, str]:
    """Return (Human Language Name, ISO code) with zero technical metadata."""
    s = str(raw_lang or "").strip()
    if not s:
        return fallback, "und"
    key = re.split(r"[-_\s]", s.lower())[0]
    if key in _ISO_LANG_MAP:
        return _ISO_LANG_MAP[key]
    clean = re.sub(r"[^A-Za-z ]+", "", s).strip()
    return (clean[:1].upper() + clean[1:]) if clean else fallback, key[:3] or "und"


def _esc_attr(val: str) -> str:
    return str(val or "").replace("\\", "\\\\").replace('"', '\\"').replace("\n", " ").replace("\r", " ")


def _needs_video_transcode(vtrack: dict[str, Any]) -> tuple[bool, bool]:
    """Return (needs_transcode, is_hevc) for browser-safe HLS MPEG-TS video."""
    vcodec = str(vtrack.get("codec_name") or vtrack.get("codec") or "").lower()
    vpix = str(vtrack.get("pix_fmt") or "").lower()
    vprof = str(vtrack.get("profile") or "").lower()
    is_hevc = bool(re.match(r"^(hevc|h265|hev1|hvc1)", vcodec))
    is_h264 = bool(re.match(r"^(h264|avc)", vcodec))
    is_10bit_or_444 = any(k in vpix for k in ("10le", "10be", "12le", "444", "422")) or "high 10" in vprof or "4:4:4" in vprof
    if is_h264 and not is_10bit_or_444:
        return False, False
    return True, is_hevc


def compute_segment_count(duration: float, seg_dur: float = HLS_SEG_DURATION) -> int:
    dur = max(float(duration or 0.0), seg_dur)
    return max(1, int(math.ceil(dur / seg_dur)))


def build_master_playlist(
    short_code: str,
    tracks_info: dict[str, Any],
    qs: str = "",
) -> str:
    """Build HLS master.m3u8 with language-only audio & subtitle renditions."""
    atracks = tracks_info.get("audio_tracks") or []
    stracks = tracks_info.get("subtitle_tracks") or []
    vtracks = tracks_info.get("video_tracks") or []
    v0 = (vtracks[0] if vtracks else {}) or {}

    lines = ["#EXTM3U", "#EXT-X-VERSION:4", "#EXT-X-INDEPENDENT-SEGMENTS"]

    # 1. Subtitles (text-based only, language-only labels, 60s segmented WebVTT)
    valid_subs: list[tuple[int, str, str]] = []
    sub_counts: dict[str, int] = {}
    for idx, tr in enumerate(stracks):
        codec = str((tr or {}).get("codec_name") or (tr or {}).get("codec") or "").lower()
        if codec in _BITMAP_SUB_CODECS:
            continue
        name, lang = format_lang_label((tr or {}).get("language") or (tr or {}).get("lang") or "", f"Subtitle {idx + 1}")
        sub_counts[name] = sub_counts.get(name, 0) + 1
        valid_subs.append((idx, name, lang))

    sub_seen: dict[str, int] = {}
    has_subs = len(valid_subs) > 0
    for idx, base_name, lang in valid_subs:
        sub_seen[base_name] = sub_seen.get(base_name, 0) + 1
        disp = f"{base_name} #{sub_seen[base_name]}" if sub_counts[base_name] > 1 else base_name
        uri = f"/api/hls/{short_code}/sub/{idx}.m3u8{qs}"
        lines.append(
            f'#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID="subs",NAME="{_esc_attr(disp)}",'
            f'LANGUAGE="{_esc_attr(lang)}",DEFAULT=NO,AUTOSELECT=NO,URI="{uri}"'
        )

    # 2. Audio tracks (language-only labels, zero codec/channel clutter)
    has_audio = len(atracks) > 0
    aud_names: list[tuple[int, str, str]] = []
    aud_counts: dict[str, int] = {}
    for idx, tr in enumerate(atracks):
        name, lang = format_lang_label((tr or {}).get("language") or (tr or {}).get("lang") or "", f"Audio {idx + 1}")
        aud_counts[name] = aud_counts.get(name, 0) + 1
        aud_names.append((idx, name, lang))

    aud_seen: dict[str, int] = {}
    for pos, (idx, base_name, lang) in enumerate(aud_names):
        aud_seen[base_name] = aud_seen.get(base_name, 0) + 1
        disp = f"{base_name} #{aud_seen[base_name]}" if aud_counts[base_name] > 1 else base_name
        is_def = "YES" if pos == 0 else "NO"
        uri = f"/api/hls/{short_code}/audio/{idx}.m3u8{qs}"
        lines.append(
            f'#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="audio",NAME="{_esc_attr(disp)}",'
            f'LANGUAGE="{_esc_attr(lang)}",DEFAULT={is_def},AUTOSELECT={is_def},URI="{uri}"'
        )

    # 3. Video variant stream (Level-accurate resolution & codecs for iOS Safari / Android / Smart TV)
    raw_w = int(v0.get("width") or 1280)
    raw_h = int(v0.get("height") or 720)
    needs_tx, _ = _needs_video_transcode(v0)
    if needs_tx and raw_w > 1920 and raw_h > 0:
        out_w = 1920
        out_h = max(180, int(round(raw_h * (1920.0 / raw_w))) & ~1)
    else:
        out_w = max(320, raw_w)
        out_h = max(180, raw_h)
    bw = 4200000 if out_h >= 1080 else (2200000 if out_h >= 720 else 1100000)
    codecs_str = "avc1.640028,mp4a.40.2" if has_audio else "avc1.640028"
    attrs = [
        f"BANDWIDTH={bw}",
        f"RESOLUTION={out_w}x{out_h}",
        f'CODECS="{codecs_str}"',
    ]
    if has_audio:
        attrs.append('AUDIO="audio"')
    if has_subs:
        attrs.append('SUBTITLES="subs"')
    lines.append(f"#EXT-X-STREAM-INF:{','.join(attrs)}")
    lines.append(f"/api/hls/{short_code}/video.m3u8{qs}")
    return "\n".join(lines) + "\n"


def build_media_playlist(
    short_code: str,
    duration: float,
    seg_url_template: str,
    seg_dur: float = HLS_SEG_DURATION,
) -> str:
    """Build Virtual-VOD media playlist (.m3u8) with exact segment durations."""
    dur = max(float(duration or 0.0), seg_dur)
    total = compute_segment_count(dur, seg_dur)
    target_dur = int(math.ceil(seg_dur))
    lines = [
        "#EXTM3U",
        "#EXT-X-VERSION:4",
        f"#EXT-X-TARGETDURATION:{target_dur}",
        "#EXT-X-MEDIA-SEQUENCE:0",
        "#EXT-X-PLAYLIST-TYPE:VOD",
    ]
    for i in range(total):
        start = i * seg_dur
        rem = dur - start
        this_dur = min(seg_dur, max(0.2, rem))
        lines.append(f"#EXTINF:{this_dur:.3f},")
        lines.append(seg_url_template.format(short_code=short_code, seg_idx=i))
    lines.append("#EXT-X-ENDLIST")
    return "\n".join(lines) + "\n"


def build_subtitle_playlist(
    short_code: str,
    sub_idx: int,
    duration: float,
    qs: str = "",
    seg_dur: float = HLS_SUB_SEG_DURATION,
) -> str:
    """Build segmented 60s WebVTT HLS VOD playlist so subtitles load in <1s at ANY seek/resume timestamp."""
    dur = max(float(duration or 0.0), seg_dur)
    total = compute_segment_count(dur, seg_dur)
    target_dur = int(math.ceil(seg_dur))
    lines = [
        "#EXTM3U",
        "#EXT-X-VERSION:4",
        f"#EXT-X-TARGETDURATION:{target_dur}",
        "#EXT-X-MEDIA-SEQUENCE:0",
        "#EXT-X-PLAYLIST-TYPE:VOD",
    ]
    for i in range(total):
        start = i * seg_dur
        rem = dur - start
        this_dur = min(seg_dur, max(0.5, rem))
        lines.append(f"#EXTINF:{this_dur:.3f},")
        lines.append(f"/api/hls/{short_code}/s/{sub_idx}/{i}.vtt{qs}")
    lines.append("#EXT-X-ENDLIST")
    return "\n".join(lines) + "\n"


def _fmt_vtt_ts(sec: float) -> str:
    sec = max(0.0, float(sec))
    ms = int(round(sec * 1000))
    h, rem = divmod(ms, 3600000)
    m, rem = divmod(rem, 60000)
    s, ms = divmod(rem, 1000)
    return f"{h:02d}:{m:02d}:{s:02d}.{ms:03d}"


def shift_vtt_forward(vtt_text: str, add_sec: float) -> str:
    """Shift WebVTT cue timestamps forward by +add_sec and attach HLS X-TIMESTAMP-MAP header."""
    raw = (vtt_text or "").replace("\r\n", "\n").replace("\r", "\n")
    out = ["WEBVTT", "X-TIMESTAMP-MAP=MPEGTS:0,LOCAL:00:00:00.000", ""]
    lines = raw.split("\n")
    i = 0
    n = len(lines)
    if i < n and lines[i].lstrip("\ufeff").startswith("WEBVTT"):
        i += 1
        while i < n and lines[i].strip() != "":
            i += 1
    while i < n:
        line = lines[i]
        m = _VTT_CUE_LINE_RE.match(line.strip())
        if not m:
            i += 1
            continue
        h1, m1, s1, ms1, h2, m2, s2, ms2, tail = m.groups()
        t1 = int(h1 or 0) * 3600 + int(m1) * 60 + int(s1) + int(ms1) / 1000.0
        t2 = int(h2 or 0) * 3600 + int(m2) * 60 + int(s2) + int(ms2) / 1000.0
        cue_body: list[str] = []
        i += 1
        while i < n and lines[i].strip() != "":
            cue_body.append(lines[i])
            i += 1
        nt1 = max(0.0, t1 + add_sec)
        nt2 = max(nt1 + 0.05, t2 + add_sec)
        out.append(f"{_fmt_vtt_ts(nt1)} --> {_fmt_vtt_ts(nt2)}{tail}")
        out.extend(cue_body)
        out.append("")
    return "\n".join(out) + "\n"


def _seg_cache_path(short_code: str, kind: str, track_idx: int, seg_idx: int, ext: str = "ts") -> str:
    os.makedirs(HLS_CACHE_DIR, exist_ok=True)
    key = hashlib.sha256(f"{short_code}:{kind}:{track_idx}:{seg_idx}".encode("utf-8")).hexdigest()[:24]
    return os.path.join(HLS_CACHE_DIR, f"{key}.{ext}")


def cancel_stale_prefetch(short_code: str, kind: str, track_idx: int, requested_seg_idx: int) -> None:
    """If the viewer sought to a different position, cancel ALL stale v/a lookahead tasks for this video."""
    prefix = f"{short_code}:"
    for skey in list(_ACTIVE_PREFETCH.keys()):
        if not skey.startswith(prefix):
            continue
        prev = _ACTIVE_PREFETCH.get(skey)
        if prev is not None:
            base_idx, task = prev
            if abs(requested_seg_idx - base_idx) > 3 and not task.done():
                task.cancel()
                _ACTIVE_PREFETCH.pop(skey, None)


async def generate_ts_segment(
    short_code: str,
    kind: str,  # "v" or "a"
    track_idx: int,
    seg_idx: int,
    duration: float,
    src_urls: list[str],
    vtrack: Optional[dict[str, Any]] = None,
    seg_dur: float = HLS_SEG_DURATION,
    is_prefetch: bool = False,
) -> bytes:
    """Generate (or serve from LRU disk cache) a PTS-aligned MPEG-TS video or audio segment."""
    if not is_prefetch:
        cancel_stale_prefetch(short_code, kind, track_idx, seg_idx)

    min_valid_bytes = 4096 if kind == "v" else 564
    cache_path = _seg_cache_path(short_code, kind, track_idx, seg_idx, "ts")
    if os.path.exists(cache_path) and os.path.getsize(cache_path) > min_valid_bytes:
        try:
            os.utime(cache_path, None)
        except Exception:
            pass
        with open(cache_path, "rb") as f:
            return f.read()

    if not shutil.which("ffmpeg"):
        raise RuntimeError("ffmpeg not installed on server")

    # Single-flight deduplication so parallel requests for the same segment share one FFmpeg run
    inflight_key = cache_path
    existing_ev = _INFLIGHT.get(inflight_key)
    if existing_ev is not None:
        try:
            await asyncio.wait_for(existing_ev.wait(), timeout=45.0)
        except asyncio.TimeoutError:
            pass
        if os.path.exists(cache_path) and os.path.getsize(cache_path) > min_valid_bytes:
            with open(cache_path, "rb") as f:
                return f.read()

    ev = asyncio.Event()
    _INFLIGHT[inflight_key] = ev
    proc = None
    try:
        start_sec = max(0.0, seg_idx * seg_dur)
        rem = max(0.5, float(duration or (start_sec + seg_dur)) - start_sec)
        clip_dur = min(seg_dur, rem)

        async with _HLS_SEG_SEM:
            if os.path.exists(cache_path) and os.path.getsize(cache_path) > min_valid_bytes:
                with open(cache_path, "rb") as f:
                    return f.read()

            stdout = b""
            base_needs_tx = _needs_video_transcode(vtrack or {})[0] if kind == "v" else False
            video_modes = ([True] if base_needs_tx else [False, True]) if kind == "v" else [False]
            ff_threads = "2" if kind == "v" else "1"
            for cand_url in src_urls:
                for force_tx in video_modes:
                    cmd = [
                        "ffmpeg", "-nostdin", "-loglevel", "error",
                        "-threads", ff_threads,
                        "-user_agent", "Mozilla/5.0",
                        "-probesize", "1000000", "-analyzeduration", "1000000",
                        "-fflags", "+genpts+discardcorrupt+igndts",
                        "-seekable", "1",
                        "-reconnect", "1", "-reconnect_streamed", "1",
                        "-reconnect_on_network_error", "1", "-reconnect_delay_max", "2",
                    ]
                    if start_sec > 0.05:
                        cmd += ["-ss", f"{start_sec:.3f}"]
                    seg_t = (clip_dur + 0.35) if (kind == "v" and not force_tx) else clip_dur
                    cmd += ["-i", cand_url, "-t", f"{seg_t:.3f}"]

                    if kind == "v":
                        cmd += ["-map", "0:v:0", "-an", "-sn", "-dn"]
                        if force_tx:
                            cmd += [
                                "-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
                                "-crf", "23", "-pix_fmt", "yuv420p", "-profile:v", "high", "-level:v", "4.0",
                                "-g", "48", "-keyint_min", "48", "-sc_threshold", "0",
                                "-force_key_frames", "expr:eq(n,0)",
                                "-vf", "scale='min(1920,iw)':-2:flags=fast_bilinear,format=yuv420p",
                                "-color_primaries", "bt709", "-color_trc", "bt709", "-colorspace", "bt709",
                            ]
                        else:
                            cmd += ["-c:v", "copy", "-bsf:v", "h264_mp4toannexb"]
                    else:
                        cmd += [
                            "-map", f"0:a:{track_idx}", "-vn", "-sn", "-dn",
                            "-af", "aresample=async=1:first_pts=0",
                            "-c:a", "aac", "-profile:a", "aac_low", "-b:a", "160k", "-ac", "2", "-ar", "48000",
                        ]

                    cmd += [
                        "-avoid_negative_ts", "make_zero",
                        "-output_ts_offset", f"{start_sec:.3f}",
                        "-muxdelay", "0", "-muxpreload", "0",
                        "-f", "mpegts",
                        "pipe:1",
                    ]

                    proc = await asyncio.create_subprocess_exec(
                        *cmd,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                    )
                    stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=45.0)
                    if proc.returncode == 0 and len(stdout) > min_valid_bytes:
                        break
                if proc is not None and proc.returncode == 0 and len(stdout) > min_valid_bytes:
                    break

            if not stdout or len(stdout) <= min_valid_bytes:
                raise RuntimeError(f"HLS segment generation failed ({kind}:{track_idx}:{seg_idx})")

            tmp_path = f"{cache_path}.tmp.{os.getpid()}.{id(ev)}"
            try:
                with open(tmp_path, "wb") as f:
                    f.write(stdout)
                os.replace(tmp_path, cache_path)
            except Exception:
                try:
                    if os.path.exists(tmp_path):
                        os.unlink(tmp_path)
                except Exception:
                    pass
            return stdout
    except BaseException:
        if proc is not None and proc.returncode is None:
            try:
                proc.kill()
                await proc.wait()
            except Exception:
                pass
        raise
    finally:
        ev.set()
        _INFLIGHT.pop(inflight_key, None)


async def generate_vtt_segment(
    short_code: str,
    sub_idx: int,
    seg_idx: int,
    duration: float,
    src_urls: list[str],
    seg_dur: float = HLS_SUB_SEG_DURATION,
) -> str:
    """Extract a 60-second WebVTT subtitle chunk at ANY timestamp via fast HTTP 206 Range seek."""
    empty_vtt = "WEBVTT\nX-TIMESTAMP-MAP=MPEGTS:0,LOCAL:00:00:00.000\n\n"
    cache_path = _seg_cache_path(short_code, "s", sub_idx, seg_idx, "vtt")
    if os.path.exists(cache_path) and os.path.getsize(cache_path) >= 6:
        try:
            os.utime(cache_path, None)
        except Exception:
            pass
        with open(cache_path, "r", encoding="utf-8", errors="replace") as f:
            return f.read()

    if not shutil.which("ffmpeg"):
        return empty_vtt

    inflight_key = cache_path
    existing_ev = _INFLIGHT.get(inflight_key)
    if existing_ev is not None:
        try:
            await asyncio.wait_for(existing_ev.wait(), timeout=25.0)
        except asyncio.TimeoutError:
            pass
        if os.path.exists(cache_path) and os.path.getsize(cache_path) >= 6:
            with open(cache_path, "r", encoding="utf-8", errors="replace") as f:
                return f.read()

    ev = asyncio.Event()
    _INFLIGHT[inflight_key] = ev
    proc = None
    try:
        start_sec = max(0.0, seg_idx * seg_dur)
        rem = max(1.0, float(duration or (start_sec + seg_dur)) - start_sec)
        clip_dur = min(seg_dur + 2.0, rem)  # +2s overlap catches cues crossing boundary cleanly

        async with _HLS_SUB_SEM:
            if os.path.exists(cache_path) and os.path.getsize(cache_path) >= 6:
                with open(cache_path, "r", encoding="utf-8", errors="replace") as f:
                    return f.read()

            raw_vtt = ""
            for cand_url in src_urls:
                cmd = [
                    "ffmpeg", "-nostdin", "-loglevel", "error", "-threads", "1",
                    "-user_agent", "Mozilla/5.0",
                    "-probesize", "2000000", "-analyzeduration", "2000000",
                    "-seekable", "1",
                    "-reconnect", "1", "-reconnect_streamed", "1",
                    "-reconnect_on_network_error", "1", "-reconnect_delay_max", "2",
                ]
                if start_sec > 0.05:
                    cmd += ["-ss", f"{start_sec:.3f}"]
                cmd += [
                    "-i", cand_url,
                    "-t", f"{clip_dur:.3f}",
                    "-vn", "-an", "-dn",
                    "-map", f"0:s:{sub_idx}",
                    "-c:s", "webvtt",
                    "-f", "webvtt",
                    "pipe:1",
                ]
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=25.0)
                if proc.returncode == 0 and stdout:
                    raw_vtt = stdout.decode("utf-8", errors="replace")
                    break

            out_vtt = shift_vtt_forward(raw_vtt, start_sec) if raw_vtt.strip() else empty_vtt
            tmp_path = f"{cache_path}.tmp.{os.getpid()}.{id(ev)}"
            try:
                with open(tmp_path, "w", encoding="utf-8") as f:
                    f.write(out_vtt)
                os.replace(tmp_path, cache_path)
            except Exception:
                try:
                    if os.path.exists(tmp_path):
                        os.unlink(tmp_path)
                except Exception:
                    pass
            return out_vtt
    except BaseException:
        if proc is not None and proc.returncode is None:
            try:
                proc.kill()
                await proc.wait()
            except Exception:
                pass
        return empty_vtt
    finally:
        ev.set()
        _INFLIGHT.pop(inflight_key, None)


def schedule_next_segment_prefetch(
    short_code: str,
    kind: str,
    track_idx: int,
    seg_idx: int,
    duration: float,
    src_urls: list[str],
    vtrack: Optional[dict[str, Any]] = None,
    lookahead: int = 2,
) -> None:
    """Lightweight seek-cancellable 2-segment (8s) lookahead strictly after the active segment completes."""
    total = compute_segment_count(duration)
    targets = []
    for step in range(1, max(1, lookahead) + 1):
        nxt = seg_idx + step
        if nxt >= total:
            break
        nxt_path = _seg_cache_path(short_code, kind, track_idx, nxt, "ts")
        if not (os.path.exists(nxt_path) or nxt_path in _INFLIGHT):
            targets.append(nxt)
    if not targets:
        return

    stream_key = f"{short_code}:{kind}:{track_idx}"
    prev = _ACTIVE_PREFETCH.get(stream_key)
    if prev is not None:
        _, prev_task = prev
        if not prev_task.done():
            prev_task.cancel()

    async def _run():
        try:
            for nxt in targets:
                await generate_ts_segment(
                    short_code, kind, track_idx, nxt, duration, src_urls, vtrack, is_prefetch=True
                )
        except asyncio.CancelledError:
            return
        except Exception:
            return
        finally:
            cur = _ACTIVE_PREFETCH.get(stream_key)
            if cur is not None and cur[0] == seg_idx:
                _ACTIVE_PREFETCH.pop(stream_key, None)

    try:
        t = asyncio.create_task(_run())
        _ACTIVE_PREFETCH[stream_key] = (seg_idx, t)
    except Exception:
        pass


def cleanup_hls_cache(max_bytes: int = HLS_CACHE_MAX_BYTES, ttl_sec: float = HLS_CACHE_TTL_SEC) -> int:
    """Evict expired or LRU HLS segments so /tmp/hitler_hls_cache never bloats the VPS."""
    if not os.path.isdir(HLS_CACHE_DIR):
        return 0
    now = time.time()
    entries: list[tuple[float, int, str]] = []
    removed = 0
    total_sz = 0
    try:
        for fn in os.listdir(HLS_CACHE_DIR):
            p = os.path.join(HLS_CACHE_DIR, fn)
            try:
                st = os.stat(p)
            except OSError:
                continue
            if (now - st.st_mtime) > ttl_sec or ".tmp." in fn or fn.endswith(".tmp"):
                try:
                    os.unlink(p)
                    removed += 1
                except OSError:
                    pass
            else:
                entries.append((st.st_mtime, st.st_size, p))
                total_sz += st.st_size
        if total_sz > max_bytes:
            entries.sort(key=lambda x: x[0])  # oldest first
            for _, sz, p in entries:
                if total_sz <= max_bytes:
                    break
                try:
                    os.unlink(p)
                    total_sz -= sz
                    removed += 1
                except OSError:
                    pass
    except Exception:
        pass
    return removed
