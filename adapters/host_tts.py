"""Host TTS synthesizer adapter for verified QQ voice replies."""

from __future__ import annotations

import inspect
import tempfile
from pathlib import Path

from ..qq_expression import SUPPORTED_VOICE_FORMATS

MAX_VOICE_BYTES = 10 * 1024 * 1024


class VoiceSynthesisError(RuntimeError):
    """Structured pre-submit TTS synthesis error carrying a fallback reason code."""

    def __init__(self, reason_code: str, detail: str = "") -> None:
        self.reason_code = reason_code
        super().__init__(detail or reason_code)


def _managed_temp_roots() -> tuple[Path, ...]:
    roots = [Path(tempfile.gettempdir()).resolve(strict=False)]
    try:
        from astrbot.core.utils.astrbot_path import get_astrbot_temp_path

        roots.append(Path(get_astrbot_temp_path()).resolve(strict=False))
    except Exception:
        pass
    return tuple(dict.fromkeys(roots))


def is_managed_temp_path(path: Path) -> bool:
    """Return True when ``path`` resides under the OS or AstrBot temp directory."""
    try:
        resolved = Path(path).resolve(strict=False)
    except OSError:
        return False
    for root in _managed_temp_roots():
        try:
            resolved.relative_to(root)
            return True
        except ValueError:
            continue
    return False


def cleanup_temp_audio(paths) -> None:
    """Remove temporary synthesized audio files safely."""
    for item in paths or ():
        if not isinstance(item, str) or not item.strip():
            continue
        try:
            Path(item).unlink(missing_ok=True)
        except OSError:
            pass


def detect_audio_format(
    data: bytes,
    *,
    path_hint: str | None = None,
    declared_format: str | None = None,
) -> str | None:
    """Sniff supported audio container format from header bytes, path suffix, or hint."""
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WAVE":
        return "wav"
    if data.startswith(b"OggS"):
        return "ogg"
    if data.startswith(b"#!AMR"):
        return "amr"
    if data.startswith(b"#!SILK_V3") or data.startswith(b"\x02#!SILK_V3"):
        return "silk"
    if data.startswith(b"ID3") or (len(data) >= 2 and data[0] == 0xFF and (data[1] & 0xE0) == 0xE0):
        return "mp3"
    if path_hint:
        suffix = Path(path_hint).suffix.lstrip(".").lower()
        if suffix in SUPPORTED_VOICE_FORMATS:
            return suffix
    if isinstance(declared_format, str):
        fmt = declared_format.strip().lower()
        if fmt in SUPPORTED_VOICE_FORMATS:
            return fmt
    return None


class HostTTSSynthesizer:
    """Synthesize outbound QQ voice audio through AstrBot's configured TTS provider."""

    def __init__(self, context, *, max_bytes: int = MAX_VOICE_BYTES) -> None:
        self.context = context
        self.max_bytes = max_bytes

    async def _resolve_provider(self, umo: str):
        async_getter = getattr(self.context, "get_using_tts_provider_async", None)
        if callable(async_getter):
            provider = async_getter(umo)
            if inspect.isawaitable(provider):
                provider = await provider
            return provider
        sync_getter = getattr(self.context, "get_using_tts_provider", None)
        if callable(sync_getter):
            return sync_getter(umo)
        return None

    async def __call__(
        self,
        text: str,
        *,
        umo: str | None = None,
        scope: str | None = None,  # noqa: ARG002
    ) -> dict:
        if not isinstance(text, str) or not text.strip():
            raise VoiceSynthesisError("VOICE_SYNTHESIS_FAILED", "blank text")
        if not isinstance(umo, str) or not umo.strip():
            raise VoiceSynthesisError("VOICE_ROUTE_UNAVAILABLE", "missing trusted umo")
        try:
            provider = await self._resolve_provider(umo.strip())
        except VoiceSynthesisError:
            raise
        except Exception as exc:
            raise VoiceSynthesisError("VOICE_PROVIDER_UNAVAILABLE", str(exc)) from exc
        if provider is None or not callable(getattr(provider, "get_audio", None)):
            raise VoiceSynthesisError("VOICE_PROVIDER_UNAVAILABLE", "no host tts provider")
        try:
            audio_out = provider.get_audio(text)
            if inspect.isawaitable(audio_out):
                audio_out = await audio_out
        except VoiceSynthesisError:
            raise
        except Exception as exc:
            raise VoiceSynthesisError("VOICE_SYNTHESIS_FAILED", str(exc)) from exc
        return self._normalize_output(audio_out)

    def _normalize_output(self, audio_out) -> dict:
        if isinstance(audio_out, (str, Path)):
            return self._from_file(Path(audio_out))
        if isinstance(audio_out, (bytes, bytearray)):
            return self._from_bytes(bytes(audio_out))
        if isinstance(audio_out, dict):
            path_val = audio_out.get("path")
            cleanup_path = (
                path_val if isinstance(path_val, str) and is_managed_temp_path(Path(path_val)) else None
            )
            try:
                if isinstance(path_val, (str, Path)) and str(path_val).strip():
                    normalized = self._from_file(
                        Path(path_val), declared_format=audio_out.get("format")
                    )
                    if cleanup_path:
                        normalized["cleanup_path"] = cleanup_path
                    return normalized
                raw = audio_out.get("data")
                if isinstance(raw, (bytes, bytearray)):
                    return self._from_bytes(
                        bytes(raw), declared_format=audio_out.get("format")
                    )
                raise VoiceSynthesisError("VOICE_FORMAT_UNSUPPORTED")
            except Exception:
                if cleanup_path:
                    cleanup_temp_audio([cleanup_path])
                raise
        raise VoiceSynthesisError("VOICE_FORMAT_UNSUPPORTED")

    def _from_file(self, path: Path, *, declared_format: str | None = None) -> dict:
        resolved = path.resolve(strict=False)
        managed = is_managed_temp_path(resolved)
        cleanup_path = str(resolved) if managed else None
        try:
            if not resolved.is_file():
                raise VoiceSynthesisError("VOICE_SYNTHESIS_FAILED", "audio file missing")
            size = resolved.stat().st_size
            if size <= 0:
                raise VoiceSynthesisError("VOICE_FORMAT_UNSUPPORTED", "empty audio file")
            if size > self.max_bytes:
                raise VoiceSynthesisError("VOICE_TOO_LARGE", f"audio size {size}")
            raw = resolved.read_bytes()
            fmt = detect_audio_format(
                raw, path_hint=str(resolved), declared_format=declared_format
            )
            if fmt not in SUPPORTED_VOICE_FORMATS:
                raise VoiceSynthesisError("VOICE_FORMAT_UNSUPPORTED", f"format={fmt}")
            return {
                "path": str(resolved),
                "data": raw,
                "format": fmt,
                "cleanup_path": cleanup_path,
            }
        except Exception:
            if cleanup_path:
                cleanup_temp_audio([cleanup_path])
            raise

    def _from_bytes(self, raw: bytes, *, declared_format: str | None = None) -> dict:
        if len(raw) <= 0:
            raise VoiceSynthesisError("VOICE_FORMAT_UNSUPPORTED", "empty audio bytes")
        if len(raw) > self.max_bytes:
            raise VoiceSynthesisError("VOICE_TOO_LARGE", f"audio size {len(raw)}")
        fmt = detect_audio_format(raw, declared_format=declared_format)
        if fmt not in SUPPORTED_VOICE_FORMATS:
            raise VoiceSynthesisError("VOICE_FORMAT_UNSUPPORTED", f"format={fmt}")
        return {
            "data": raw,
            "format": fmt,
            "cleanup_path": None,
        }


def build_host_tts_synthesizer(context) -> HostTTSSynthesizer | None:
    """Return HostTTSSynthesizer when the AstrBot context exposes TTS lookup."""
    if context is None:
        return None
    if callable(getattr(context, "get_using_tts_provider_async", None)) or callable(
        getattr(context, "get_using_tts_provider", None)
    ):
        return HostTTSSynthesizer(context)
    return None
