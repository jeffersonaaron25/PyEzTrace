import contextvars
import fnmatch
import inspect
import math
import os
import random
import re
import sys
import threading
import time
import traceback
import types
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, List, Optional, Pattern, Sequence, Set, TypeVar, Union
import warnings
try:
    import resource  # Unix-specific
except Exception:
    resource = None  # type: ignore
from pyeztrace.setup import Setup
from pyeztrace.custom_logging import Logging
from pyeztrace.exceptions import has_private_exception_details, protect_exception_details
from pyeztrace.otel import start_span, record_exception, is_enabled
from pyeztrace.config import config

# Marker attribute for wrapped functions
_TRACED_ATTRIBUTE = '_pyeztrace_wrapped'

# ContextVar to track functions currently being traced in the execution path
_currently_tracing = contextvars.ContextVar('_pyeztrace_currently_tracing', default=set())

# ContextVar to maintain parent-child relationship for call hierarchy
_call_stack_ids = contextvars.ContextVar('_pyeztrace_call_stack_ids', default=tuple())

# ContextVar to propagate redaction configuration across parent/child spans
_active_redaction = contextvars.ContextVar('_pyeztrace_active_redaction', default=None)


_PREDEFINED_VALUE_PATTERNS: Dict[str, List[Pattern[str]]] = {
    # Personally identifiable information (PII)
    "pii": [
        re.compile(r"[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}", re.IGNORECASE),  # Email addresses
        re.compile(r"\b(?:\d[ -]*?){13,16}\b"),  # Credit card-like sequences
        re.compile(r"\b\d{3}-\d{2}-\d{4}\b"),  # SSN format
        re.compile(r"\b\+?\d{1,3}?[\s-]?(?:\(\d{3}\)|\d{3})[\s-]?\d{3}[\s-]?\d{4}\b"),  # Phone numbers
    ],
    # Protected health information (PHI)
    "phi": [
        re.compile(r"\b(?:0?[1-9]|1[0-2])/[0-3]?\d/(?:19|20)\d{2}\b"),  # MM/DD/YYYY dates
        re.compile(r"\b(?:MRN|Medical\s*Record\s*Number)[:\s]*\w+\b", re.IGNORECASE),
    ],
}


@dataclass(frozen=True)
class RedactionSettings:
    keys: Optional[Set[str]] = None
    pattern: Optional[Pattern[str]] = None
    value_patterns: Optional[List[Pattern[str]]] = None

    def should_redact_key(self, key: Any) -> bool:
        key_str = str(key)
        if self.keys is not None and key_str.lower() in self.keys:
            return True
        if self.pattern is not None and self.pattern.search(key_str):
            return True
        return False

    def should_redact_value(self, value: Any) -> bool:
        if not self.value_patterns:
            return False

        if isinstance(value, (dict, list, tuple, set, frozenset)):
            return False

        try:
            value_str = value if isinstance(value, str) else str(value)
        except Exception:
            return False

        for pattern in self.value_patterns:
            try:
                if pattern.search(value_str):
                    return True
            except Exception:
                continue
        return False


def _build_redaction_settings(
    redact_keys: Optional[Iterable[str]] = None,
    redact_pattern: Optional[Union[str, Pattern[str]]] = None,
    redact_value_patterns: Optional[Iterable[Union[str, Pattern[str]]]] = None,
    presets: Optional[Iterable[str]] = None,
) -> Optional[RedactionSettings]:
    keys_set = None
    if redact_keys:
        keys_set = {str(k).lower() for k in redact_keys}

    compiled_pattern: Optional[Pattern[str]] = None
    if redact_pattern:
        if isinstance(redact_pattern, str):
            try:
                compiled_pattern = re.compile(redact_pattern, re.IGNORECASE)
            except re.error as exc:
                warnings.warn(f"Ignoring invalid redaction pattern '{redact_pattern}': {exc}")
        else:
            compiled_pattern = redact_pattern
    else:
        compiled_pattern = redact_pattern

    compiled_value_patterns: List[Pattern[str]] = []
    if presets:
        for preset in presets:
            preset_key = str(preset).lower()
            compiled_value_patterns.extend(_PREDEFINED_VALUE_PATTERNS.get(preset_key, []))

    if redact_value_patterns:
        for pat in redact_value_patterns:
            if isinstance(pat, str):
                preset_key = pat.lower()
                if preset_key in _PREDEFINED_VALUE_PATTERNS:
                    compiled_value_patterns.extend(_PREDEFINED_VALUE_PATTERNS[preset_key])
                    continue
                try:
                    compiled_value_patterns.append(re.compile(pat, re.IGNORECASE))
                except re.error as exc:
                    warnings.warn(f"Ignoring invalid redaction value pattern '{pat}': {exc}")
            else:
                compiled_value_patterns.append(pat)

    if keys_set or compiled_pattern or compiled_value_patterns:
        return RedactionSettings(
            keys=keys_set, pattern=compiled_pattern, value_patterns=compiled_value_patterns or None
        )
    return None


_sentinel = object()
_cached_env_redaction = None
_cached_env_version = _sentinel

def _redaction_from_env() -> Optional[RedactionSettings]:
    global _cached_env_redaction, _cached_env_version
    env_keys = (
        os.environ.get("EZTRACE_REDACT_KEYS"),
        os.environ.get("EZTRACE_REDACT_PATTERN"),
        os.environ.get("EZTRACE_REDACT_VALUE_PATTERNS"),
        os.environ.get("EZTRACE_REDACT_PRESETS")
    )
    if _cached_env_version == env_keys:
        return _cached_env_redaction

    _cached_env_version = env_keys
    keys_env, pattern_env, value_patterns_env, presets_env = env_keys

    keys = None
    if keys_env:
        keys = [k.strip() for k in keys_env.split(",") if k.strip()]

    value_patterns = None
    if value_patterns_env:
        value_patterns = [p.strip() for p in value_patterns_env.split(",") if p.strip()]

    presets = None
    if presets_env:
        presets = [p.strip() for p in presets_env.split(",") if p.strip()]

    _cached_env_redaction = _build_redaction_settings(keys, pattern_env, value_patterns, presets)
    return _cached_env_redaction


_global_redaction_override: Optional[RedactionSettings] = None
_logger_lock = threading.Lock()
_logger_instance: Optional[Logging] = None


def _ensure_otel_initialized_early() -> None:
    """Initialize OTEL before recursive monkey-patching starts."""
    try:
        is_enabled()
    except Exception:
        # OTEL failures are handled by otel.py; tracing should keep working.
        pass


def set_global_redaction(
    redact_keys: Optional[Iterable[str]] = None,
    redact_pattern: Optional[Union[str, Pattern[str]]] = None,
    redact_value_patterns: Optional[Iterable[Union[str, Pattern[str]]]] = None,
    presets: Optional[Iterable[str]] = None,
) -> None:
    """Set a global redaction configuration used when no per-trace settings are provided."""
    global _global_redaction_override
    _global_redaction_override = _build_redaction_settings(
        redact_keys, redact_pattern, redact_value_patterns, presets
    )


def _resolve_redaction(
    redaction: Optional[RedactionSettings] = None,
) -> Optional[RedactionSettings]:
    if redaction is not None:
        return redaction

    current = _active_redaction.get()
    if current is not None:
        return current

    if _global_redaction_override is not None:
        return _global_redaction_override

    return _redaction_from_env()


def _trace_exception_details(exc, span=None, *, include_stack=False):
    # An exception or a source line in its traceback can flatten fields into
    # free text. The structured redactor cannot reliably apply key rules here.
    private = _resolve_redaction() is not None or has_private_exception_details(exc)
    if private:
        protect_exception_details(exc)
    record_exception(span, exc, hide_details=private)
    if private:
        return type(exc).__qualname__, None
    return str(exc), traceback.format_exc() if include_stack else None


def _compact_exception_metadata(exc):
    """Small structured evidence; never flatten the exception or stack."""
    details = {"exception_type": type(exc).__qualname__}
    if has_private_exception_details(exc):
        return details
    tb = exc.__traceback__
    for _ in range(256):
        if tb is None:
            break
        if tb.tb_next is None:
            name = os.path.basename(tb.tb_frame.f_code.co_filename)
            if re.fullmatch(r'[\w.-]{1,64}', name) and 0 < tb.tb_lineno < 10**9:
                details["origin"] = f"{name}:{tb.tb_lineno}"
            break
        tb = tb.tb_next
    return details


def _print_trace_failure(func, exc):
    message, stack_trace = _trace_exception_details(exc, include_stack=True)
    print(f"TRACE ERROR: {func.__qualname__} - {message}")
    if stack_trace is not None:
        print(stack_trace, end="", file=sys.stderr)


def _get_start_cpu() -> Optional[float]:
    if getattr(config, "disable_resource_metrics", False):
        return None
    return time.process_time()


def _get_cpu_time(start_cpu: Optional[float]) -> Optional[float]:
    if start_cpu is None or getattr(config, "disable_resource_metrics", False):
        return None
    return time.process_time() - start_cpu


def _get_current_rss_snapshot() -> tuple[Optional[int], str]:
    """Best-effort RSS snapshot with measurement mode metadata.

    Uses /proc/self/statm when available to capture the current RSS. Falls back to
    ``resource.getrusage`` (which reports the historical peak) if reading from
    /proc is not possible.
    """
    if getattr(config, "disable_resource_metrics", False):
        return None, "disabled"

    try:
        # On Windows, os.sysconf is not available and raises AttributeError.
        # Guard the call so we can gracefully fall back.
        if hasattr(os, "sysconf"):
            page_size = os.sysconf("SC_PAGE_SIZE")
            with open("/proc/self/statm", "r", encoding="utf-8") as statm:
                parts = statm.readline().split()
                if len(parts) >= 2:
                    resident_pages = int(parts[1])
                    return int(resident_pages * page_size / 1024), "current_rss"
    except (OSError, ValueError, AttributeError):
        # Any issues with sysconf or /proc access fall through to the portable fallback
        pass

    if resource is not None:
        try:
            peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            # On macOS ru_maxrss is bytes; on Linux it is already KB.
            if sys.platform == "darwin":
                peak = int(peak / 1024)
            return int(peak), "peak_rusage"
        except Exception:
            return None, "unavailable"

    return None, "unavailable"


def _get_current_rss_kb() -> Optional[int]:
    """Best-effort snapshot of the current resident set size (in KB)."""
    rss_kb, _mode = _get_current_rss_snapshot()
    return rss_kb

def ensure_initialized():
    """Ensure EzTrace is initialized with sensible defaults if not already done."""
    global _logger_instance
    if _logger_instance is not None and Logging._configured:
        return _logger_instance

    with _logger_lock:
        if _logger_instance is not None and Logging._configured:
            return _logger_instance

        try:
            if not Setup.is_setup_done():
                try:
                    # Try to get main script name
                    project_name = sys.argv[0].split('/')[-1].replace('.py', '') if sys.argv else None

                    # If running in interactive mode or argv[0] is empty, try module name
                    if not project_name or project_name == '' or project_name == '-c':
                        # Try to get calling module name
                        frame = inspect.currentframe()
                        if frame:
                            try:
                                frame = frame.f_back
                                if frame and frame.f_globals:
                                    module_name = frame.f_globals.get('__name__')
                                    if module_name and module_name != '__main__':
                                        project_name = module_name.split('.')[0]
                            finally:
                                del frame

                    # Fallback
                    if not project_name or project_name == '':
                        project_name = "EzTrace"

                    Setup.initialize(project_name)
                except Exception as e:
                    # Last resort fallback
                    if not Setup.is_setup_done():
                        Setup.initialize("EzTrace")
                    print(f"Warning: Error during tracer initialization: {str(e)}")
        except Exception as e:
            # Catastrophic failure - print and continue
            print(f"Critical error in EzTrace initialization: {str(e)}")
        _logger_instance = Logging()
        return _logger_instance

class _LazyLoggingProxy:
    """Resolve the logger lazily to avoid import-time setup side effects."""

    def __getattr__(self, item: str):
        # Ensure setup/logging is initialized exactly once, then resolve from the
        # Logging class first so monkeypatched static methods keep their original
        # call signatures (i.e., no instance binding of a patched plain function).
        ensure_initialized()
        if hasattr(Logging, item):
            return getattr(Logging, item)
        return getattr(ensure_initialized(), item)


logging = _LazyLoggingProxy()

def _safe_to_wrap(obj):
    """
    Check if an object is safe to wrap with our tracer.
    Returns False if:
    1. It's not a callable function/method
    2. It's already wrapped by our tracer
    """
    # Check if already wrapped
    if hasattr(obj, _TRACED_ATTRIBUTE):
        return False

    # Early return for None value
    if obj is None:
        return False

    # Only wrap python-level functions / coroutines / builtins / methods, skip everything else
    return (
        inspect.isfunction(obj)
        or inspect.iscoroutinefunction(obj)
        or inspect.ismethod(obj)  # Added support for methods
        or (inspect.isbuiltin(obj) and getattr(obj, "__module__", "") and getattr(obj, "__module__", "").startswith("builtins"))
    )

def _safe_preview_value(
    value: Any,
    max_len: int = 200,
    redaction: Optional[RedactionSettings] = None,
) -> Any:
    """
    Produce a JSON-serializable, size-bounded preview of a value.
    Falls back to type name and truncated repr for complex objects.
    """
    try:
        redaction = _resolve_redaction(redaction)
        if redaction is not None and redaction.should_redact_value(value):
            return "<redacted>"
        # Primitive types pass through
        if value is None or isinstance(value, (bool, int, float, str)):
            if isinstance(value, str) and len(value) > max_len:
                return value[:max_len] + "…"
            return value
        # Simple containers: preview recursively but bounded
        if isinstance(value, (list, tuple, set, frozenset)):
            if isinstance(value, (set, frozenset)):
                elements = list(value)
                preview = []
                redacted_in_tail = False
                for idx, v in enumerate(elements):
                    is_redacted = redaction is not None and redaction.should_redact_value(v)
                    if idx < 5:
                        if is_redacted:
                            preview.append("<redacted>")
                        else:
                            preview.append(_safe_preview_value(v, max_len=max_len // 2, redaction=redaction))
                    elif is_redacted:
                        redacted_in_tail = True
                if len(elements) > 5:
                    if redacted_in_tail:
                        preview.append("<redacted>")
                    preview.append("…")
                return preview

            preview = []
            for v in list(value)[:5]:
                if redaction is not None and redaction.should_redact_value(v):
                    preview.append("<redacted>")
                else:
                    preview.append(_safe_preview_value(v, max_len=max_len // 2, redaction=redaction))
            if len(value) > 5:
                preview.append("…")
            return preview
        if isinstance(value, dict):
            preview_items = {}
            for i, (k, v) in enumerate(list(value.items())[:5]):
                key_str = str(k)
                if redaction is not None and redaction.should_redact_key(key_str):
                    preview_items[key_str] = "<redacted>"
                elif redaction is not None and redaction.should_redact_value(v):
                    preview_items[key_str] = "<redacted>"
                else:
                    preview_items[key_str] = _safe_preview_value(v, max_len=max_len // 2, redaction=redaction)
            if len(value) > 5:
                preview_items["…"] = "…"
            return preview_items
        # Fallback: type name and truncated repr
        text = repr(value)
        if len(text) > max_len:
            text = text[:max_len] + "…"
        return {"type": type(value).__name__, "repr": text}
    except Exception:
        try:
            return {"type": type(value).__name__}
        except Exception:
            return "<unrepr>"

def _preview_args_kwargs(
    args: tuple,
    kwargs: dict,
    redaction: Optional[RedactionSettings] = None,
) -> Dict[str, Any]:
    """Return safe previews for args and kwargs."""
    redaction = _resolve_redaction(redaction)
    try:
        args_preview = [_safe_preview_value(a, redaction=redaction) for a in list(args)[:5]]
        if len(args) > 5:
            args_preview.append("…")
    except Exception:
        args_preview = ["<args_unavailable>"]
    try:
        kwargs_preview = {}
        for k, v in list(kwargs.items())[:8]:
            key_str = str(k)
            if redaction is not None and redaction.should_redact_key(key_str):
                kwargs_preview[key_str] = "<redacted>"
            elif redaction is not None and redaction.should_redact_value(v):
                kwargs_preview[key_str] = "<redacted>"
            else:
                kwargs_preview[key_str] = _safe_preview_value(v, redaction=redaction)
        if len(kwargs) > 8:
            kwargs_preview["…"] = "…"
    except Exception:
        kwargs_preview = {"<kwargs_unavailable>": True}
    return {"args_preview": args_preview, "kwargs_preview": kwargs_preview}

# ContextVar to indicate tracing is active
tracing_active = contextvars.ContextVar("tracing_active", default=False)

_SAMPLE_RATE_ENV = "EZTRACE_SAMPLE_RATE"
_ADAPTIVE_SAMPLING_ENV = "EZTRACE_ADAPTIVE_SAMPLING"
_ADAPTIVE_SLOW_THRESHOLD_ENV = "EZTRACE_ADAPTIVE_SLOW_THRESHOLD"
_DEFAULT_ADAPTIVE_SLOW_THRESHOLD_SECONDS = 1.0


@dataclass
class _SamplingState:
    mode: str  # "emit" | "drop" | "buffer"
    adaptive_slow_threshold_seconds: float = _DEFAULT_ADAPTIVE_SLOW_THRESHOLD_SECONDS
    forced_keep: bool = False
    buffered_events: List[Dict[str, Any]] = field(default_factory=list)


_active_sampling = contextvars.ContextVar("_pyeztrace_active_sampling", default=None)


def _parse_sample_rate(value: Any, source: str, default: float = 1.0) -> float:
    if value is None:
        return default
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        warnings.warn(f"Ignoring invalid {source}={value!r}; expected float in [0.0, 1.0].")
        return default
    if not math.isfinite(parsed) or parsed < 0.0 or parsed > 1.0:
        warnings.warn(f"Ignoring invalid {source}={value!r}; expected float in [0.0, 1.0].")
        return default
    return parsed


def _parse_sample_rate_override(sample_rate: Optional[float]) -> Optional[float]:
    if sample_rate is None:
        return None
    try:
        parsed = float(sample_rate)
    except (TypeError, ValueError) as exc:
        raise ValueError("trace(sample_rate=...) must be a float in [0.0, 1.0].") from exc
    if not math.isfinite(parsed) or parsed < 0.0 or parsed > 1.0:
        raise ValueError("trace(sample_rate=...) must be a float in [0.0, 1.0].")
    return parsed


def _parse_bool_override(name: str, value: Optional[bool]) -> Optional[bool]:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    raise ValueError(f"trace({name}=...) must be a bool.")


def _parse_non_negative_float_override(name: str, value: Optional[float]) -> Optional[float]:
    if value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"trace({name}=...) must be a float >= 0.0.") from exc
    if not math.isfinite(parsed) or parsed < 0.0:
        raise ValueError(f"trace({name}=...) must be a float >= 0.0.")
    return parsed


def _env_bool(name: str, default: bool = False) -> bool:
    value = os.environ.get(name)
    if value is None:
        return default
    return value.lower() in {"1", "true", "yes", "on"}


_cached_sample_rate = 1.0
_cached_sample_rate_env = _sentinel

def _resolve_sample_rate(local_sample_rate: Optional[float]) -> float:
    if local_sample_rate is not None:
        return local_sample_rate
    global _cached_sample_rate, _cached_sample_rate_env
    env_val = os.environ.get(_SAMPLE_RATE_ENV)
    if env_val != _cached_sample_rate_env:
        _cached_sample_rate_env = env_val
        _cached_sample_rate = _parse_sample_rate(env_val, _SAMPLE_RATE_ENV, default=1.0)
    return _cached_sample_rate


_cached_adaptive_sampling = False
_cached_adaptive_sampling_env = _sentinel

def _resolve_adaptive_sampling(local_adaptive_sampling: Optional[bool]) -> bool:
    if local_adaptive_sampling is not None:
        return local_adaptive_sampling
    global _cached_adaptive_sampling, _cached_adaptive_sampling_env
    env_val = os.environ.get(_ADAPTIVE_SAMPLING_ENV)
    if env_val != _cached_adaptive_sampling_env:
        _cached_adaptive_sampling_env = env_val
        _cached_adaptive_sampling = _env_bool(_ADAPTIVE_SAMPLING_ENV, default=False)
    return _cached_adaptive_sampling


_cached_slow_threshold = _DEFAULT_ADAPTIVE_SLOW_THRESHOLD_SECONDS
_cached_slow_threshold_env = _sentinel

def _resolve_adaptive_slow_threshold(local_threshold: Optional[float]) -> float:
    if local_threshold is not None:
        return local_threshold
    global _cached_slow_threshold, _cached_slow_threshold_env
    env_val = os.environ.get(_ADAPTIVE_SLOW_THRESHOLD_ENV)
    if env_val != _cached_slow_threshold_env:
        _cached_slow_threshold_env = env_val
        if env_val is None:
            _cached_slow_threshold = _DEFAULT_ADAPTIVE_SLOW_THRESHOLD_SECONDS
        else:
            try:
                parsed = float(env_val)
            except (TypeError, ValueError):
                warnings.warn(
                    f"Ignoring invalid {_ADAPTIVE_SLOW_THRESHOLD_ENV}={env_val!r}; expected float >= 0.0."
                )
                parsed = _DEFAULT_ADAPTIVE_SLOW_THRESHOLD_SECONDS
            if not math.isfinite(parsed) or parsed < 0.0:
                warnings.warn(
                    f"Ignoring invalid {_ADAPTIVE_SLOW_THRESHOLD_ENV}={env_val!r}; expected float >= 0.0."
                )
                parsed = _DEFAULT_ADAPTIVE_SLOW_THRESHOLD_SECONDS
            _cached_slow_threshold = parsed
    return _cached_slow_threshold


def _decide_sampling_mode(sample_rate: float, adaptive: bool) -> str:
    if sample_rate >= 1.0:
        return "emit"
    keep = random.random() < sample_rate
    if keep:
        return "emit"
    return "buffer" if adaptive else "drop"


def _start_sampling_scope(
    local_sample_rate: Optional[float],
    local_adaptive_sampling: Optional[bool],
    local_adaptive_slow_threshold: Optional[float],
) -> tuple[_SamplingState, Any, bool]:
    current = _active_sampling.get()
    if current is not None:
        return current, None, False

    sample_rate = _resolve_sample_rate(local_sample_rate)
    adaptive = _resolve_adaptive_sampling(local_adaptive_sampling)
    threshold = _resolve_adaptive_slow_threshold(local_adaptive_slow_threshold)
    state = _SamplingState(
        mode=_decide_sampling_mode(sample_rate, adaptive),
        adaptive_slow_threshold_seconds=threshold,
    )
    token = _active_sampling.set(state)
    return state, token, True


def _emit_log(level: str, message: str, **kwargs: Any) -> None:
    emit_kwargs = dict(kwargs)
    level_override = emit_kwargs.pop("_eztrace_level_override", None)
    if level_override is not None:
        emit_kwargs["_eztrace_level_override"] = level_override
    if level == "INFO":
        logging.log_info(message, **emit_kwargs)
    else:
        logging.log_error(message, **emit_kwargs)


def _sampled_log(level: str, message: str, **kwargs: Any) -> None:
    state = _active_sampling.get()
    if state is None or state.mode == "emit":
        _emit_log(level, message, **kwargs)
        return
    if state.mode == "drop":
        return
    event_kwargs = dict(kwargs)
    event_kwargs["_eztrace_level_override"] = Setup.get_level()
    state.buffered_events.append({"kind": "log", "level": level, "message": message, "kwargs": event_kwargs})
    if level == "ERROR":
        state.forced_keep = True


def _sampled_log_info(message: str, **kwargs: Any) -> None:
    _sampled_log("INFO", message, **kwargs)


def _sampled_log_error(message: str, **kwargs: Any) -> None:
    _sampled_log("ERROR", message, **kwargs)


def _sampled_record_metric(func_name: str, duration: float) -> None:
    state = _active_sampling.get()
    if state is None or state.mode == "emit":
        logging.record_metric(func_name, duration)
        return
    if state.mode == "drop":
        return
    state.buffered_events.append({"kind": "metric", "func_name": func_name, "duration": duration})


def _finalize_sampling_scope(
    state: _SamplingState,
    token: Any,
    is_root_scope: bool,
    *,
    duration: Optional[float] = None,
    had_error: bool = False,
) -> None:
    if not is_root_scope:
        return
    try:
        if state.mode == "buffer":
            if had_error:
                state.forced_keep = True
            if duration is not None and duration >= state.adaptive_slow_threshold_seconds:
                state.forced_keep = True
            if state.forced_keep:
                for event in state.buffered_events:
                    if event["kind"] == "log":
                        _emit_log(event["level"], event["message"], **event["kwargs"])
                    elif event["kind"] == "metric":
                        logging.record_metric(event["func_name"], event["duration"])
            state.buffered_events.clear()
    finally:
        if token is not None:
            _active_sampling.reset(token)

class trace_children_in_module:
    """
    Context manager to monkey-patch all functions in a module (or class) with a child-tracing decorator.
    Robust for concurrent tracing: uses a global reference counter and registry to coordinate patching.
    Only active when tracing_active is True.
    """
    _global_patches: Dict[int, Dict[str, Any]] = {}
    _global_lock = threading.Lock()

    def __init__(self, module_or_class: Any, child_decorator: Callable[[Callable[..., Any]], Callable[..., Any]]) -> None:
        self.module_or_class = module_or_class
        self.child_decorator = child_decorator
        self.originals: Dict[str, Callable[..., Any]] = {}

    def __enter__(self) -> None:
        key = id(self.module_or_class)
        with trace_children_in_module._global_lock:
            if key not in trace_children_in_module._global_patches:
                # First entry globally: patch and record originals
                originals = {}

                # Different handling for modules vs classes
                is_module = isinstance(self.module_or_class, types.ModuleType)
                if is_module:
                    # For modules, use __dict__ directly
                    items = list(self.module_or_class.__dict__.items())
                else:
                    # For classes, we need to get all attributes including methods
                    items = []
                    # Add regular attributes
                    for name, obj in self.module_or_class.__dict__.items():
                        items.append((name, obj))

                    # Get all special methods we want to trace
                    special_methods = ["__call__", "__init__", "__str__", "__repr__",
                                      "__eq__", "__lt__", "__gt__", "__le__", "__ge__"]

                    # Add any missing special methods
                    for name in special_methods:
                        if hasattr(self.module_or_class, name) and name not in self.module_or_class.__dict__:
                            items.append((name, getattr(self.module_or_class, name)))

                # Now patch all applicable items
                try:
                    for name, obj in items:
                        # Skip special methods that shouldn't be traced for classes
                        if not is_module:
                            if name.startswith('__') and name not in ['__init__', '__call__']:
                                continue

                        descriptor_type = None
                        original_callable = None
                        extra_descriptor_attrs = {}

                        if isinstance(obj, staticmethod):
                            original_callable = obj.__func__
                            descriptor_type = staticmethod
                            if hasattr(obj, "__isabstractmethod__"):
                                extra_descriptor_attrs["__isabstractmethod__"] = obj.__isabstractmethod__
                        elif isinstance(obj, classmethod):
                            original_callable = obj.__func__
                            descriptor_type = classmethod
                            if hasattr(obj, "__isabstractmethod__"):
                                extra_descriptor_attrs["__isabstractmethod__"] = obj.__isabstractmethod__
                        elif _safe_to_wrap(obj):
                            original_callable = obj
                        else:
                            continue

                        if original_callable is None or not _safe_to_wrap(original_callable) or hasattr(original_callable, _TRACED_ATTRIBUTE):
                            continue

                        if callable(original_callable):
                            wrapped = self.child_decorator(original_callable)

                            if descriptor_type is not None:
                                wrapped_descriptor = descriptor_type(wrapped)
                                for attr_name, attr_value in extra_descriptor_attrs.items():
                                    try:
                                        setattr(wrapped_descriptor, attr_name, attr_value)
                                    except (AttributeError, TypeError):
                                        setattr(wrapped, attr_name, attr_value)
                                originals[name] = obj
                                setattr(self.module_or_class, name, wrapped_descriptor)
                            else:
                                originals[name] = obj
                                setattr(self.module_or_class, name, wrapped)
                except Exception:
                    # Rollback successfully patched items
                    for name, orig in originals.items():
                        try:
                            setattr(self.module_or_class, name, orig)
                        except Exception:
                            pass
                    raise

                trace_children_in_module._global_patches[key] = {
                    "ref_count": 1,
                    "originals": originals
                }
            else:
                # Increment global ref count
                trace_children_in_module._global_patches[key]["ref_count"] += 1

    async def __aenter__(self) -> 'trace_children_in_module':
        self.__enter__()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        self.__exit__(None, None, None)

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        key = id(self.module_or_class)
        with trace_children_in_module._global_lock:
            if key in trace_children_in_module._global_patches:
                entry = trace_children_in_module._global_patches[key]
                entry["ref_count"] -= 1
                if entry["ref_count"] == 0:
                    # Last exit: restore originals
                    for name, obj in entry["originals"].items():
                        setattr(self.module_or_class, name, obj)
                    del trace_children_in_module._global_patches[key]


F = TypeVar("F", bound=Callable[..., Any])

def child_trace_decorator(func: F) -> F:
    """
    Decorator for child functions: only logs if tracing_active is True.
    """
    import functools

    # Skip decoration entirely if we know we're not in a tracing context
    # This avoids the additional function call overhead
    if not tracing_active.get():
        return func

    if inspect.iscoroutinefunction(func):
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            if not tracing_active.get():
                return await func(*args, **kwargs)

            # Get the function ID
            func_id = id(func)

            # Get the current set of functions being traced in this execution path
            currently_tracing = _currently_tracing.get()

            # Check if already tracing this function in this execution path
            if func_id in currently_tracing:
                # Already being traced - avoid double tracing
                return await func(*args, **kwargs)

            # Add to currently tracing set
            new_tracing = currently_tracing.copy()
            new_tracing.add(func_id)
            token = _currently_tracing.set(new_tracing)
            # Manage call stack for parent-child linking
            stack_before = _call_stack_ids.get()
            new_stack = tuple(list(stack_before) + [uuid.uuid4().hex])
            call_id = new_stack[-1]
            parent_id = stack_before[-1] if stack_before else None
            stack_token = _call_stack_ids.set(new_stack)

            # Normal tracing logic
            Setup.increment_level()
            redaction = _resolve_redaction(None)
            previews = _preview_args_kwargs(args, kwargs, redaction=redaction)
            start_ts = time.time()
            # Resource snapshots
            start_cpu = _get_start_cpu()
            mem_before, mem_mode_before = _get_current_rss_snapshot()
            _sampled_log_info(
                f"called...",
                fn_type="child",
                function=func.__qualname__,
                event="start",
                status="running",
                call_id=call_id,
                parent_id=parent_id,
                time_epoch=start_ts,
                **previews
            )
            start = time.time()
            with start_span(func.__qualname__, {"fn.type": "child"}) as _span:
                try:
                    with logging.with_context(call_id=call_id, parent_id=parent_id):
                        result = await func(*args, **kwargs)
                    end = time.time()
                    duration = end - start
                    # Metrics capture
                    cpu_time = _get_cpu_time(start_cpu)
                    mem_after, mem_mode_after = _get_current_rss_snapshot()
                    mem_delta = None
                    if mem_after is not None and mem_before is not None:
                        mem_delta = mem_after - mem_before
                    mem_mode = mem_mode_after if mem_mode_after != "unavailable" else mem_mode_before
                    _sampled_log_info(
                        f"Ok.",
                        fn_type="child",
                        function=func.__qualname__,
                        duration=duration,
                        event="end",
                        status="success",
                        call_id=call_id,
                        parent_id=parent_id,
                        time_epoch=time.time(),
                        cpu_time=cpu_time,
                        mem_peak_kb=mem_after,
                        mem_rss_kb=mem_after,
                        mem_delta_kb=mem_delta,
                        mem_mode=mem_mode,
                        result_preview=_safe_preview_value(result, redaction=redaction)
                    )
                    _sampled_record_metric(func.__qualname__, duration)
                    return result
                except Exception as e:
                    error_message, _ = _trace_exception_details(e, _span)
                    _sampled_log_error(
                        f"Error: {error_message}",
                        fn_type="child",
                        function=func.__qualname__,
                        event="error",
                        **_compact_exception_metadata(e),
                        status="error",
                        call_id=call_id,
                        parent_id=parent_id,
                        time_epoch=time.time()
                    )
                    setattr(e, "_eztrace_logged", True)
                    raise
                finally:
                    Setup.decrement_level()
                    _currently_tracing.reset(token)
                    try:
                        _call_stack_ids.reset(stack_token)
                    except Exception:
                        pass

        # Mark as wrapped
        setattr(wrapper, _TRACED_ATTRIBUTE, True)
        return wrapper

    elif inspect.isasyncgenfunction(func):
        @functools.wraps(func)
        async def async_generator_wrapper(*args, **kwargs):
            if not tracing_active.get():
                async for item in func(*args, **kwargs):
                    yield item
                return

            func_id = id(func)
            currently_tracing = _currently_tracing.get()
            if func_id in currently_tracing:
                async for item in func(*args, **kwargs):
                    yield item
                return

            new_tracing = currently_tracing.copy()
            new_tracing.add(func_id)
            tracing_token = _currently_tracing.set(new_tracing)
            stack_before = _call_stack_ids.get()
            new_stack = tuple(list(stack_before) + [uuid.uuid4().hex])
            call_id = new_stack[-1]
            parent_id = stack_before[-1] if stack_before else None
            stack_token = _call_stack_ids.set(new_stack)

            Setup.increment_level()
            redaction = _resolve_redaction(None)
            previews = _preview_args_kwargs(args, kwargs, redaction=redaction)
            start_ts = time.time()
            start_cpu = _get_start_cpu()
            mem_before, mem_mode_before = _get_current_rss_snapshot()
            _sampled_log_info(
                "called async generator...",
                fn_type="child",
                function=func.__qualname__,
                event="start",
                status="running",
                call_id=call_id,
                parent_id=parent_id,
                time_epoch=start_ts,
                **previews,
            )

            start = time.time()
            completed = False
            try:
                with start_span(func.__qualname__, {"fn.type": "child"}) as span:
                    try:
                        with logging.with_context(call_id=call_id, parent_id=parent_id):
                            async for item in func(*args, **kwargs):
                                yield item
                        completed = True
                    except Exception as exc:
                        error_message, _ = _trace_exception_details(exc, span)
                        _sampled_log_error(
                            f"Error: {error_message}",
                            fn_type="child",
                            function=func.__qualname__,
                            event="error",
                            **_compact_exception_metadata(exc),
                            status="error",
                            call_id=call_id,
                            parent_id=parent_id,
                            time_epoch=time.time(),
                        )
                        setattr(exc, "_eztrace_logged", True)
                        raise

                if completed:
                    end_ts = time.time()
                    duration = end_ts - start
                    cpu_time = _get_cpu_time(start_cpu)
                    mem_after, mem_mode_after = _get_current_rss_snapshot()
                    mem_delta = None
                    if mem_after is not None and mem_before is not None:
                        mem_delta = mem_after - mem_before
                    mem_mode = mem_mode_after if mem_mode_after != "unavailable" else mem_mode_before
                    _sampled_log_info(
                        "Ok.",
                        fn_type="child",
                        function=func.__qualname__,
                        duration=duration,
                        event="end",
                        status="success",
                        call_id=call_id,
                        parent_id=parent_id,
                        time_epoch=end_ts,
                        cpu_time=cpu_time,
                        mem_peak_kb=mem_after,
                        mem_rss_kb=mem_after,
                        mem_delta_kb=mem_delta,
                        mem_mode=mem_mode,
                    )
                    _sampled_record_metric(func.__qualname__, duration)
            finally:
                Setup.decrement_level()
                _currently_tracing.reset(tracing_token)
                _call_stack_ids.reset(stack_token)

        setattr(async_generator_wrapper, _TRACED_ATTRIBUTE, True)
        return async_generator_wrapper

    elif inspect.isgeneratorfunction(func):
        @functools.wraps(func)
        def generator_wrapper(*args, **kwargs):
            if not tracing_active.get():
                return (yield from func(*args, **kwargs))

            func_id = id(func)
            currently_tracing = _currently_tracing.get()
            if func_id in currently_tracing:
                return (yield from func(*args, **kwargs))

            new_tracing = currently_tracing.copy()
            new_tracing.add(func_id)
            tracing_token = _currently_tracing.set(new_tracing)
            stack_before = _call_stack_ids.get()
            new_stack = tuple(list(stack_before) + [uuid.uuid4().hex])
            call_id = new_stack[-1]
            parent_id = stack_before[-1] if stack_before else None
            stack_token = _call_stack_ids.set(new_stack)

            Setup.increment_level()
            redaction = _resolve_redaction(None)
            previews = _preview_args_kwargs(args, kwargs, redaction=redaction)
            start_ts = time.time()
            start_cpu = _get_start_cpu()
            mem_before, mem_mode_before = _get_current_rss_snapshot()
            _sampled_log_info(
                "called generator...",
                fn_type="child",
                function=func.__qualname__,
                event="start",
                status="running",
                call_id=call_id,
                parent_id=parent_id,
                time_epoch=start_ts,
                **previews,
            )

            start = time.time()
            completed = False
            generator_result = None
            try:
                with start_span(func.__qualname__, {"fn.type": "child"}) as span:
                    try:
                        with logging.with_context(call_id=call_id, parent_id=parent_id):
                            generator_result = yield from func(*args, **kwargs)
                        completed = True
                    except Exception as exc:
                        error_message, _ = _trace_exception_details(exc, span)
                        _sampled_log_error(
                            f"Error: {error_message}",
                            fn_type="child",
                            function=func.__qualname__,
                            event="error",
                            **_compact_exception_metadata(exc),
                            status="error",
                            call_id=call_id,
                            parent_id=parent_id,
                            time_epoch=time.time(),
                        )
                        setattr(exc, "_eztrace_logged", True)
                        raise

                if completed:
                    end_ts = time.time()
                    duration = end_ts - start
                    cpu_time = _get_cpu_time(start_cpu)
                    mem_after, mem_mode_after = _get_current_rss_snapshot()
                    mem_delta = None
                    if mem_after is not None and mem_before is not None:
                        mem_delta = mem_after - mem_before
                    mem_mode = mem_mode_after if mem_mode_after != "unavailable" else mem_mode_before
                    _sampled_log_info(
                        "Ok.",
                        fn_type="child",
                        function=func.__qualname__,
                        duration=duration,
                        event="end",
                        status="success",
                        call_id=call_id,
                        parent_id=parent_id,
                        time_epoch=end_ts,
                        cpu_time=cpu_time,
                        mem_peak_kb=mem_after,
                        mem_rss_kb=mem_after,
                        mem_delta_kb=mem_delta,
                        mem_mode=mem_mode,
                    )
                    _sampled_record_metric(func.__qualname__, duration)
                    return generator_result
            finally:
                Setup.decrement_level()
                _currently_tracing.reset(tracing_token)
                _call_stack_ids.reset(stack_token)

        setattr(generator_wrapper, _TRACED_ATTRIBUTE, True)
        return generator_wrapper

    else:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            if not tracing_active.get():
                return func(*args, **kwargs)

            # Get the function ID
            func_id = id(func)

            # Get the current set of functions being traced in this execution path
            currently_tracing = _currently_tracing.get()

            # Check if already tracing this function in this execution path
            if func_id in currently_tracing:
                # Already being traced - avoid double tracing
                return func(*args, **kwargs)

            # Add to currently tracing set
            new_tracing = currently_tracing.copy()
            new_tracing.add(func_id)
            token = _currently_tracing.set(new_tracing)
            # Manage call stack for parent-child linking
            stack_before = _call_stack_ids.get()
            new_stack = tuple(list(stack_before) + [uuid.uuid4().hex])
            call_id = new_stack[-1]
            parent_id = stack_before[-1] if stack_before else None
            stack_token = _call_stack_ids.set(new_stack)

            # Normal tracing logic
            Setup.increment_level()
            redaction = _resolve_redaction(None)
            previews = _preview_args_kwargs(args, kwargs, redaction=redaction)
            start_ts = time.time()
            # Resource snapshots
            start_cpu = _get_start_cpu()
            mem_before, mem_mode_before = _get_current_rss_snapshot()
            _sampled_log_info(
                f"called...",
                fn_type="child",
                function=func.__qualname__,
                event="start",
                status="running",
                call_id=call_id,
                parent_id=parent_id,
                time_epoch=start_ts,
                **previews
            )
            start = time.time()
            with start_span(func.__qualname__, {"fn.type": "child"}) as _span:
                try:
                    with logging.with_context(call_id=call_id, parent_id=parent_id):
                        result = func(*args, **kwargs)
                    end = time.time()
                    duration = end - start
                    # Metrics capture
                    cpu_time = _get_cpu_time(start_cpu)
                    mem_after, mem_mode_after = _get_current_rss_snapshot()
                    mem_delta = None
                    if mem_after is not None and mem_before is not None:
                        mem_delta = mem_after - mem_before
                    mem_mode = mem_mode_after if mem_mode_after != "unavailable" else mem_mode_before
                    _sampled_log_info(
                        f"Ok.",
                        fn_type="child",
                        function=func.__qualname__,
                        duration=duration,
                        event="end",
                        status="success",
                        call_id=call_id,
                        parent_id=parent_id,
                        time_epoch=time.time(),
                        cpu_time=cpu_time,
                        mem_peak_kb=mem_after,
                        mem_rss_kb=mem_after,
                        mem_delta_kb=mem_delta,
                        mem_mode=mem_mode,
                        result_preview=_safe_preview_value(result, redaction=redaction)
                    )
                    _sampled_record_metric(func.__qualname__, duration)
                    return result
                except Exception as e:
                    error_message, _ = _trace_exception_details(e, _span)
                    _sampled_log_error(
                        f"Error: {error_message}",
                        fn_type="child",
                        function=func.__qualname__,
                        event="error",
                        **_compact_exception_metadata(e),
                        status="error",
                        call_id=call_id,
                        parent_id=parent_id,
                        time_epoch=time.time()
                    )
                    setattr(e, "_eztrace_logged", True)
                    raise
                finally:
                    Setup.decrement_level()
                    _currently_tracing.reset(token)
                    try:
                        _call_stack_ids.reset(stack_token)
                    except Exception:
                        pass

        # Mark as wrapped
        setattr(wrapper, _TRACED_ATTRIBUTE, True)
        return wrapper

T = TypeVar("T")

def trace(
    message: Optional[str] = None,
    stack: bool = False,
    sample_rate: Optional[float] = None,
    adaptive_sampling: Optional[bool] = None,
    adaptive_slow_threshold: Optional[float] = None,
    modules_or_classes: Optional[Union[Any, Sequence[Any]]] = None,
    include: Optional[Sequence[str]] = None,
    exclude: Optional[Sequence[str]] = None,
    recursive_depth: int = 0,  # 0 = only direct module, 1+ = levels of imports to trace
    module_pattern: Optional[str] = None,  # e.g., "myapp.*" to limit recursion scope
    redact_keys: Optional[Sequence[str]] = None,
    redact_pattern: Optional[Union[str, Pattern[str]]] = None,
    redact_value_patterns: Optional[Sequence[Union[str, Pattern[str]]]] = None,
    redact_presets: Optional[Sequence[str]] = None,
) -> Callable[[T], T]:
    """
    Decorator for parent function. Enables tracing for all child functions in the given modules or classes.

    If modules_or_classes is None, it will automatically patch the module where the parent function is defined.
    Accepts a single module/class or a list of modules/classes for cross-module tracing.
    Handles both sync and async parent functions.
    Supports selective tracing via include/exclude patterns (function names).

    Parameters:
        message: Optional message to include in error logs
        stack: Whether to show stack trace for errors
        sample_rate: Optional local sampling rate override in [0.0, 1.0]
        adaptive_sampling: Optional local adaptive sampling override
        adaptive_slow_threshold: Optional local slow-threshold override (seconds, >= 0.0)
        modules_or_classes: Modules or classes to trace
        include: Function names to include (glob patterns)
        exclude: Function names to exclude (glob patterns)
        recursive_depth: How many levels of imports to trace (0 = only direct module)
        module_pattern: Pattern to match module names for recursive tracing (e.g., "myapp.*")
        redact_keys: Iterable of keys to redact from previews (case-insensitive)
        redact_pattern: Regex pattern for keys to redact from previews
        redact_value_patterns: Regex patterns (or preset names) that trigger value redaction even when keys are unknown
        redact_presets: Preset groups (e.g., "pii", "phi") to enable value redaction patterns
    """
    configured_redaction = _build_redaction_settings(
        redact_keys, redact_pattern, redact_value_patterns, redact_presets
    )
    local_sample_rate = _parse_sample_rate_override(sample_rate)
    local_adaptive_sampling = _parse_bool_override("adaptive_sampling", adaptive_sampling)
    local_adaptive_slow_threshold = _parse_non_negative_float_override(
        "adaptive_slow_threshold", adaptive_slow_threshold
    )

    def _should_trace(func_name: str) -> bool:
        if include:
            if not any(fnmatch.fnmatch(func_name, pat) for pat in include):
                return False
        if exclude:
            if any(fnmatch.fnmatch(func_name, pat) for pat in exclude):
                return False
        return True

    def make_child_decorator(orig_decorator):
        def selective_decorator(func):
            if _safe_to_wrap(func) and hasattr(func, "__name__") and _should_trace(func.__name__):
                return orig_decorator(func)
            return func
        return selective_decorator

    def _get_recursive_modules(module, depth, pattern=None, visited=None):
        """Recursively collect modules based on depth and pattern."""
        if visited is None:
            visited = set()

        if depth <= 0 or id(module) in visited:
            return []

        # Track visited modules to prevent circular references
        visited.add(id(module))

        imported_modules = []
        try:
            # Look for imported modules
            for name, obj in module.__dict__.items():
                # Only process modules
                if not isinstance(obj, types.ModuleType):
                    continue

                # Skip standard library and critical system modules
                if obj.__name__.startswith(('_', 'builtins', 'sys', 'os', 'logging', 'asyncio', 'threading')):
                    continue

                # Skip the tracer module itself to prevent circular tracing
                if obj.__name__ == 'pyeztrace.tracer':
                    continue

                # Apply pattern filter if provided
                if pattern and not fnmatch.fnmatch(obj.__name__, pattern):
                    continue

                # Skip if already visited
                if id(obj) in visited:
                    continue

                imported_modules.append(obj)

                # Recurse with reduced depth
                if depth > 1:
                    sub_modules = _get_recursive_modules(obj, depth-1, pattern, visited)
                    imported_modules.extend(sub_modules)
        except (AttributeError, ImportError) as e:
            # Skip modules we can't process
            logging.log_debug(f"Error processing module {getattr(module, '__name__', 'unknown')}: {str(e)}")

        return imported_modules

    def decorator(func: T) -> T:
        def _get_targets() -> List[Any]:
            """Get modules to trace based on parameters and recursive settings."""
            # Start with directly specified modules
            targets = []
            base_modules = []

            # Handle directly specified modules
            if modules_or_classes is None:
                # Default to the module containing the decorated function
                mod = sys.modules.get(func.__module__)
                if mod is not None:
                    base_modules.append(mod)
            elif isinstance(modules_or_classes, (list, tuple, set)):
                base_modules.extend(modules_or_classes)
            else:
                base_modules.append(modules_or_classes)

            # Always include directly specified modules
            targets.extend(base_modules)

            # If recursive_depth > 0, add imports from the base modules
            if recursive_depth > 0:
                visited = set()  # Track modules we've seen to avoid duplicates
                for base_module in base_modules:
                    if isinstance(base_module, types.ModuleType):
                        recursive_mods = _get_recursive_modules(
                            base_module,
                            recursive_depth,
                            module_pattern,
                            visited
                        )
                        # Add unique modules
                        for mod in recursive_mods:
                            if id(mod) not in [id(t) for t in targets]:
                                targets.append(mod)
            return targets

        # Special case: decorator applied to a class
        if inspect.isclass(func):
            # Copy the class dictionary to avoid modifying during iteration
            attrs = dict(func.__dict__)

            # Wrap each method with trace while preserving descriptor semantics
            for name, attr in attrs.items():
                # Skip special methods that shouldn't be traced
                if name.startswith('__') and name not in ['__init__', '__call__']:
                    continue

                descriptor_type = None
                original_callable = None
                extra_descriptor_attrs = {}

                if isinstance(attr, staticmethod):
                    original_callable = attr.__func__
                    descriptor_type = staticmethod
                    if hasattr(attr, "__isabstractmethod__"):
                        extra_descriptor_attrs["__isabstractmethod__"] = attr.__isabstractmethod__
                elif isinstance(attr, classmethod):
                    original_callable = attr.__func__
                    descriptor_type = classmethod
                    if hasattr(attr, "__isabstractmethod__"):
                        extra_descriptor_attrs["__isabstractmethod__"] = attr.__isabstractmethod__
                elif _safe_to_wrap(attr):
                    original_callable = attr
                else:
                    continue

                if original_callable is None or not _safe_to_wrap(original_callable) or hasattr(original_callable, _TRACED_ATTRIBUTE):
                    continue

                # When a method is called, we need to make sure the method name includes the class name
                method_trace = trace(
                    message=message,
                    stack=stack,
                    sample_rate=local_sample_rate,
                    adaptive_sampling=local_adaptive_sampling,
                    adaptive_slow_threshold=local_adaptive_slow_threshold,
                    include=include,
                    exclude=exclude,
                    redact_keys=redact_keys,
                    redact_pattern=redact_pattern,
                    redact_value_patterns=redact_value_patterns,
                    redact_presets=redact_presets,
                )

                wrapped_method = method_trace(original_callable)

                if descriptor_type is not None:
                    wrapped_descriptor = descriptor_type(wrapped_method)
                    for attr_name, attr_value in extra_descriptor_attrs.items():
                        try:
                            setattr(wrapped_descriptor, attr_name, attr_value)
                        except (AttributeError, TypeError):
                            setattr(wrapped_method, attr_name, attr_value)
                    setattr(func, name, wrapped_descriptor)
                else:
                    setattr(func, name, wrapped_method)

            # Mark the class as traced
            setattr(func, _TRACED_ATTRIBUTE, True)

            return func

        import functools
        if inspect.iscoroutinefunction(func):
            @functools.wraps(func)
            async def async_wrapper(*args, **kwargs):
                redaction_token = None
                token = None
                tracing_token = None
                stack_token = None
                sampling_state = None
                sampling_token = None
                sampling_root_scope = False
                trace_duration: Optional[float] = None
                trace_had_error = False
                try:
                    # Initialize if not already done
                    ensure_initialized()
                    _ensure_otel_initialized_early()
                    sampling_state, sampling_token, sampling_root_scope = _start_sampling_scope(
                        local_sample_rate, local_adaptive_sampling, local_adaptive_slow_threshold
                    )
                    if sampling_state.mode == "drop":
                        return await func(*args, **kwargs)

                    redaction_to_use = _resolve_redaction(configured_redaction)
                    redaction_token = _active_redaction.set(redaction_to_use)
                    token = tracing_active.set(True)
                    Setup.increment_level()

                    # Get the function ID
                    func_id = id(func)

                    # Get the current set of functions being traced
                    currently_tracing = _currently_tracing.get()

                    # Add to currently tracing set
                    new_tracing = currently_tracing.copy()
                    new_tracing.add(func_id)
                    tracing_token = _currently_tracing.set(new_tracing)
                    # Manage call stack for parent-child linking
                    stack_before = _call_stack_ids.get()
                    new_stack = tuple(list(stack_before) + [uuid.uuid4().hex])
                    call_id = new_stack[-1]
                    parent_id = stack_before[-1] if stack_before else None
                    stack_token = _call_stack_ids.set(new_stack)

                    previews = _preview_args_kwargs(args, kwargs, redaction=redaction_to_use)
                    start_ts = time.time()
                    # Resource snapshots
                    start_cpu = _get_start_cpu()
                    mem_before, mem_mode_before = _get_current_rss_snapshot()
                    _sampled_log_info(
                        f"called...",
                        fn_type="parent",
                        function=func.__qualname__,
                        event="start",
                        status="running",
                        call_id=call_id,
                        parent_id=parent_id,
                        time_epoch=start_ts,
                        **previews
                    )
                    start = time.time()

                    targets = _get_targets()
                    managers = []
                    try:
                        if targets:
                            managers = [trace_children_in_module(t, make_child_decorator(child_trace_decorator)) for t in targets]
                            for m in managers:
                                await m.__aenter__()
                        with start_span(func.__qualname__, {"fn.type": "parent"}) as _span:
                            try:
                                with logging.with_context(call_id=call_id, parent_id=parent_id):
                                    result = await func(*args, **kwargs)
                                end = time.time()
                                duration = end - start
                                trace_duration = duration
                                # Metrics capture
                                cpu_time = _get_cpu_time(start_cpu)
                                mem_after, mem_mode_after = _get_current_rss_snapshot()
                                mem_delta = None
                                if mem_after is not None and mem_before is not None:
                                    mem_delta = mem_after - mem_before
                                mem_mode = mem_mode_after if mem_mode_after != "unavailable" else mem_mode_before
                                _sampled_log_info(
                                    f"Ok.",
                                    fn_type="parent",
                                    function=func.__qualname__,
                                    duration=duration,
                                    event="end",
                                    status="success",
                                    call_id=call_id,
                                    parent_id=parent_id,
                                    time_epoch=time.time(),
                                    cpu_time=cpu_time,
                                    mem_peak_kb=mem_after,
                                    mem_rss_kb=mem_after,
                                    mem_delta_kb=mem_delta,
                                    mem_mode=mem_mode,
                                    result_preview=_safe_preview_value(result, redaction=redaction_to_use)
                                )
                                _sampled_record_metric(func.__qualname__, duration)
                                return result
                            except Exception as e:
                                end = time.time()
                                trace_duration = end - start
                                trace_had_error = True
                                error_message, stack_trace = _trace_exception_details(e, _span, include_stack=stack)
                                if message:
                                    error_message = f"{message} -> {error_message}"
                                _sampled_log_error(
                                    f"Error: {error_message}",
                                    fn_type="parent",
                                    function=func.__qualname__,
                                    duration=trace_duration,
                                    event="error",
                                    **_compact_exception_metadata(e),
                                    status="error",
                                    call_id=call_id,
                                    parent_id=parent_id,
                                    time_epoch=end
                                )
                                setattr(e, "_eztrace_logged", True)
                                if stack_trace is not None:
                                    _sampled_log_error(
                                        stack_trace,
                                        fn_type="parent",
                                        function=func.__qualname__,
                                        event="stack",
                                        status="error",
                                        call_id=call_id,
                                        parent_id=parent_id,
                                        time_epoch=time.time(),
                                    )
                                raise
                    finally:
                        # Clean up context managers even if an exception occurs
                        for m in reversed(managers):
                            try:
                                await m.__aexit__(None, None, None)
                            except Exception:
                                pass  # Prevent cleanup exceptions from masking the original error
                except Exception as e:
                    # In drop mode, function errors are application errors, not tracer failures.
                    if sampling_state is not None and sampling_state.mode == "drop":
                        raise
                    # If the wrapped function error was already logged, propagate cleanly.
                    if getattr(e, "_eztrace_logged", False):
                        raise
                    # Fallback for catastrophic tracer setup failures only.
                    _print_trace_failure(func, e)
                    raise
                finally:
                    try:
                        if token is not None:
                            Setup.decrement_level()
                            tracing_active.reset(token)
                        if redaction_token is not None:
                            _active_redaction.reset(redaction_token)
                        if tracing_token is not None:
                            _currently_tracing.reset(tracing_token)
                        if stack_token is not None:
                            _call_stack_ids.reset(stack_token)
                    except Exception:
                        pass  # Last-resort exception handling
                    if sampling_state is not None:
                        _finalize_sampling_scope(
                            sampling_state,
                            sampling_token,
                            sampling_root_scope,
                            duration=trace_duration,
                            had_error=trace_had_error,
                        )

            # Mark as wrapped
            setattr(async_wrapper, _TRACED_ATTRIBUTE, True)
            return async_wrapper

        elif inspect.isasyncgenfunction(func):
            @functools.wraps(func)
            async def async_generator_wrapper(*args, **kwargs):
                redaction_token = None
                token = None
                tracing_token = None
                stack_token = None
                sampling_state = None
                sampling_token = None
                sampling_root_scope = False
                trace_duration: Optional[float] = None
                trace_had_error = False
                targets = _get_targets()
                managers = []
                try:
                    ensure_initialized()
                    _ensure_otel_initialized_early()
                    sampling_state, sampling_token, sampling_root_scope = _start_sampling_scope(
                        local_sample_rate, local_adaptive_sampling, local_adaptive_slow_threshold
                    )
                    if sampling_state.mode == "drop":
                        async for item in func(*args, **kwargs):
                            yield item
                        return

                    redaction_to_use = _resolve_redaction(configured_redaction)
                    redaction_token = _active_redaction.set(redaction_to_use)
                    token = tracing_active.set(True)
                    Setup.increment_level()

                    func_id = id(func)
                    currently_tracing = _currently_tracing.get()
                    new_tracing = currently_tracing.copy()
                    new_tracing.add(func_id)
                    tracing_token = _currently_tracing.set(new_tracing)

                    stack_before = _call_stack_ids.get()
                    new_stack = tuple(list(stack_before) + [uuid.uuid4().hex])
                    call_id = new_stack[-1]
                    parent_id = stack_before[-1] if stack_before else None
                    stack_token = _call_stack_ids.set(new_stack)

                    previews = _preview_args_kwargs(args, kwargs, redaction=redaction_to_use)
                    start_ts = time.time()
                    start_cpu = _get_start_cpu()
                    mem_before, mem_mode_before = _get_current_rss_snapshot()
                    _sampled_log_info(
                        f"called async generator...",
                        fn_type="parent",
                        function=func.__qualname__,
                        event="start",
                        call_id=call_id,
                        parent_id=parent_id,
                        time_epoch=start_ts,
                        **previews
                    )
                    start = time.time()

                    if targets:
                        managers = [trace_children_in_module(t, make_child_decorator(child_trace_decorator)) for t in targets]
                        for m in managers:
                            await m.__aenter__()

                    span_cm = start_span(func.__qualname__, {"fn.type": "parent"})
                    _span = span_cm.__enter__()
                    try:
                        with logging.with_context(call_id=call_id, parent_id=parent_id):
                            gen = func(*args, **kwargs)
                            async for item in gen:
                                yield item
                        end = time.time()
                        trace_duration = end - start
                        cpu_time = _get_cpu_time(start_cpu)
                        mem_after, mem_mode_after = _get_current_rss_snapshot()
                        mem_delta = None
                        if mem_after is not None and mem_before is not None:
                            mem_delta = mem_after - mem_before
                        mem_mode = mem_mode_after if mem_mode_after != "unavailable" else mem_mode_before
                        _sampled_log_info(
                            f"Ok.",
                            fn_type="parent",
                            function=func.__qualname__,
                            duration=trace_duration,
                            event="end",
                            call_id=call_id,
                            parent_id=parent_id,
                            time_epoch=time.time(),
                            cpu_time=cpu_time,
                            mem_peak_kb=mem_after,
                            mem_rss_kb=mem_after,
                            mem_delta_kb=mem_delta,
                            mem_mode=mem_mode,
                        )
                        _sampled_record_metric(func.__qualname__, trace_duration)
                    except Exception as e:
                        end = time.time()
                        trace_duration = end - start
                        trace_had_error = True
                        error_message, stack_trace = _trace_exception_details(e, _span, include_stack=stack)
                        if message:
                            error_message = f"{message} -> {error_message}"
                        _sampled_log_error(
                            f"Error: {error_message}",
                            fn_type="parent",
                            function=func.__qualname__,
                            duration=trace_duration,
                            event="error",
                            **_compact_exception_metadata(e),
                            status="error",
                            call_id=call_id,
                            parent_id=parent_id,
                            time_epoch=end
                        )
                        setattr(e, "_eztrace_logged", True)
                        if stack_trace is not None:
                            _sampled_log_error(
                                stack_trace,
                                fn_type="parent",
                                function=func.__qualname__,
                                event="stack",
                                status="error",
                                call_id=call_id,
                                parent_id=parent_id,
                                time_epoch=time.time(),
                            )
                        raise
                    finally:
                        span_cm.__exit__(None, None, None)
                except Exception as e:
                    if sampling_state is not None and sampling_state.mode == "drop":
                        raise
                    if getattr(e, "_eztrace_logged", False):
                        raise
                    _print_trace_failure(func, e)
                    raise
                finally:
                    # Clean up context managers even if an exception occurs
                    for m in reversed(managers):
                        try:
                            await m.__aexit__(None, None, None)
                        except Exception:
                            pass
                    try:
                        if token is not None:
                            Setup.decrement_level()
                            tracing_active.reset(token)
                        if redaction_token is not None:
                            _active_redaction.reset(redaction_token)
                        if tracing_token is not None:
                            _currently_tracing.reset(tracing_token)
                        if stack_token is not None:
                            _call_stack_ids.reset(stack_token)
                    except Exception:
                        pass
                    if sampling_state is not None:
                        _finalize_sampling_scope(
                            sampling_state,
                            sampling_token,
                            sampling_root_scope,
                            duration=trace_duration,
                            had_error=trace_had_error,
                        )

            setattr(async_generator_wrapper, _TRACED_ATTRIBUTE, True)
            return async_generator_wrapper

        elif inspect.isgeneratorfunction(func):
            @functools.wraps(func)
            def generator_wrapper(*args, **kwargs):
                redaction_token = None
                token = None
                tracing_token = None
                stack_token = None
                sampling_state = None
                sampling_token = None
                sampling_root_scope = False
                trace_duration: Optional[float] = None
                trace_had_error = False
                targets = _get_targets()
                managers = []
                try:
                    ensure_initialized()
                    _ensure_otel_initialized_early()
                    sampling_state, sampling_token, sampling_root_scope = _start_sampling_scope(
                        local_sample_rate, local_adaptive_sampling, local_adaptive_slow_threshold
                    )
                    if sampling_state.mode == "drop":
                        return (yield from func(*args, **kwargs))

                    redaction_to_use = _resolve_redaction(configured_redaction)
                    redaction_token = _active_redaction.set(redaction_to_use)
                    token = tracing_active.set(True)
                    Setup.increment_level()

                    func_id = id(func)
                    currently_tracing = _currently_tracing.get()
                    new_tracing = currently_tracing.copy()
                    new_tracing.add(func_id)
                    tracing_token = _currently_tracing.set(new_tracing)

                    stack_before = _call_stack_ids.get()
                    new_stack = tuple(list(stack_before) + [uuid.uuid4().hex])
                    call_id = new_stack[-1]
                    parent_id = stack_before[-1] if stack_before else None
                    stack_token = _call_stack_ids.set(new_stack)

                    previews = _preview_args_kwargs(args, kwargs, redaction=redaction_to_use)
                    start_ts = time.time()
                    start_cpu = _get_start_cpu()
                    mem_before, mem_mode_before = _get_current_rss_snapshot()
                    _sampled_log_info(
                        f"called generator...",
                        fn_type="parent",
                        function=func.__qualname__,
                        event="start",
                        call_id=call_id,
                        parent_id=parent_id,
                        time_epoch=start_ts,
                        **previews
                    )
                    start = time.time()

                    if targets:
                        managers = [trace_children_in_module(t, make_child_decorator(child_trace_decorator)) for t in targets]
                        for m in managers:
                            m.__enter__()

                    span_cm = start_span(func.__qualname__, {"fn.type": "parent"})
                    _span = span_cm.__enter__()
                    try:
                        with logging.with_context(call_id=call_id, parent_id=parent_id):
                            gen = func(*args, **kwargs)
                            generator_result = yield from gen
                        end = time.time()
                        trace_duration = end - start
                        cpu_time = _get_cpu_time(start_cpu)
                        mem_after, mem_mode_after = _get_current_rss_snapshot()
                        mem_delta = None
                        if mem_after is not None and mem_before is not None:
                            mem_delta = mem_after - mem_before
                        mem_mode = mem_mode_after if mem_mode_after != "unavailable" else mem_mode_before
                        _sampled_log_info(
                            f"Ok.",
                            fn_type="parent",
                            function=func.__qualname__,
                            duration=trace_duration,
                            event="end",
                            call_id=call_id,
                            parent_id=parent_id,
                            time_epoch=time.time(),
                            cpu_time=cpu_time,
                            mem_peak_kb=mem_after,
                            mem_rss_kb=mem_after,
                            mem_delta_kb=mem_delta,
                            mem_mode=mem_mode,
                        )
                        _sampled_record_metric(func.__qualname__, trace_duration)
                        return generator_result
                    except Exception as e:
                        end = time.time()
                        trace_duration = end - start
                        trace_had_error = True
                        error_message, stack_trace = _trace_exception_details(e, _span, include_stack=stack)
                        if message:
                            error_message = f"{message} -> {error_message}"
                        _sampled_log_error(
                            f"Error: {error_message}",
                            fn_type="parent",
                            function=func.__qualname__,
                            duration=trace_duration,
                            event="error",
                            **_compact_exception_metadata(e),
                            status="error",
                            call_id=call_id,
                            parent_id=parent_id,
                            time_epoch=end
                        )
                        setattr(e, "_eztrace_logged", True)
                        if stack_trace is not None:
                            _sampled_log_error(
                                stack_trace,
                                fn_type="parent",
                                function=func.__qualname__,
                                event="stack",
                                status="error",
                                call_id=call_id,
                                parent_id=parent_id,
                                time_epoch=time.time(),
                            )
                        raise
                    finally:
                        span_cm.__exit__(None, None, None)
                except Exception as e:
                    if sampling_state is not None and sampling_state.mode == "drop":
                        raise
                    if getattr(e, "_eztrace_logged", False):
                        raise
                    _print_trace_failure(func, e)
                    raise
                finally:
                    # Clean up context managers even if an exception occurs
                    for m in reversed(managers):
                        try:
                            m.__exit__(None, None, None)
                        except Exception:
                            pass
                    try:
                        if token is not None:
                            Setup.decrement_level()
                            tracing_active.reset(token)
                        if redaction_token is not None:
                            _active_redaction.reset(redaction_token)
                        if tracing_token is not None:
                            _currently_tracing.reset(tracing_token)
                        if stack_token is not None:
                            _call_stack_ids.reset(stack_token)
                    except Exception:
                        pass
                    if sampling_state is not None:
                        _finalize_sampling_scope(
                            sampling_state,
                            sampling_token,
                            sampling_root_scope,
                            duration=trace_duration,
                            had_error=trace_had_error,
                        )

            setattr(generator_wrapper, _TRACED_ATTRIBUTE, True)
            return generator_wrapper

        else:
            @functools.wraps(func)
            def wrapper(*args, **kwargs):
                redaction_token = None
                token = None
                tracing_token = None
                stack_token = None
                sampling_state = None
                sampling_token = None
                sampling_root_scope = False
                trace_duration: Optional[float] = None
                trace_had_error = False
                try:
                    # Initialize if not already done
                    ensure_initialized()
                    _ensure_otel_initialized_early()
                    sampling_state, sampling_token, sampling_root_scope = _start_sampling_scope(
                        local_sample_rate, local_adaptive_sampling, local_adaptive_slow_threshold
                    )
                    if sampling_state.mode == "drop":
                        return func(*args, **kwargs)

                    redaction_to_use = _resolve_redaction(configured_redaction)
                    redaction_token = _active_redaction.set(redaction_to_use)
                    token = tracing_active.set(True)
                    Setup.increment_level()

                    # Get the function ID
                    func_id = id(func)

                    # Get the current set of functions being traced
                    currently_tracing = _currently_tracing.get()

                    # Add to currently tracing set
                    new_tracing = currently_tracing.copy()
                    new_tracing.add(func_id)
                    tracing_token = _currently_tracing.set(new_tracing)
                    # Manage call stack for parent-child linking
                    stack_before = _call_stack_ids.get()
                    new_stack = tuple(list(stack_before) + [uuid.uuid4().hex])
                    call_id = new_stack[-1]
                    parent_id = stack_before[-1] if stack_before else None
                    stack_token = _call_stack_ids.set(new_stack)

                    previews = _preview_args_kwargs(args, kwargs, redaction=redaction_to_use)
                    start_ts = time.time()
                    # Resource snapshots
                    start_cpu = _get_start_cpu()
                    mem_before, mem_mode_before = _get_current_rss_snapshot()
                    _sampled_log_info(
                        f"called...",
                        fn_type="parent",
                        function=func.__qualname__,
                        event="start",
                        call_id=call_id,
                        parent_id=parent_id,
                        time_epoch=start_ts,
                        **previews
                    )
                    start = time.time()

                    targets = _get_targets()
                    managers = []
                    try:
                        if targets:
                            managers = [trace_children_in_module(t, make_child_decorator(child_trace_decorator)) for t in targets]
                            for m in managers:
                                m.__enter__()
                        with start_span(func.__qualname__, {"fn.type": "parent"}) as _span:
                            try:
                                with logging.with_context(call_id=call_id, parent_id=parent_id):
                                    result = func(*args, **kwargs)
                                end = time.time()
                                duration = end - start
                                trace_duration = duration
                                # Metrics capture
                                cpu_time = _get_cpu_time(start_cpu)
                                mem_after, mem_mode_after = _get_current_rss_snapshot()
                                mem_delta = None
                                if mem_after is not None and mem_before is not None:
                                    mem_delta = mem_after - mem_before
                                mem_mode = mem_mode_after if mem_mode_after != "unavailable" else mem_mode_before
                                _sampled_log_info(
                                    f"Ok.",
                                    fn_type="parent",
                                    function=func.__qualname__,
                                    duration=duration,
                                    event="end",
                                    call_id=call_id,
                                    parent_id=parent_id,
                                    time_epoch=time.time(),
                                    cpu_time=cpu_time,
                                    mem_peak_kb=mem_after,
                                    mem_rss_kb=mem_after,
                                    mem_delta_kb=mem_delta,
                                    mem_mode=mem_mode,
                                    result_preview=_safe_preview_value(result, redaction=redaction_to_use)
                                )
                                _sampled_record_metric(func.__qualname__, duration)
                                return result
                            except Exception as e:
                                end = time.time()
                                duration = end - start
                                trace_duration = duration
                                trace_had_error = True
                                error_message, stack_trace = _trace_exception_details(e, _span, include_stack=stack)
                                if message:
                                    error_message = f"{message} -> {error_message}"
                                _sampled_log_error(
                                    f"Error: {error_message}",
                                    fn_type="parent",
                                    function=func.__qualname__,
                                    duration=duration,
                                    event="error",
                                    **_compact_exception_metadata(e),
                                    status="error",
                                    call_id=call_id,
                                    parent_id=parent_id,
                                    time_epoch=end
                                )
                                setattr(e, "_eztrace_logged", True)
                                if stack_trace is not None:
                                    _sampled_log_error(
                                        stack_trace,
                                        fn_type="parent",
                                        function=func.__qualname__,
                                        event="stack",
                                        status="error",
                                        call_id=call_id,
                                        parent_id=parent_id,
                                        time_epoch=time.time(),
                                    )
                                raise
                    finally:
                        # Clean up context managers even if an exception occurs
                        for m in reversed(managers):
                            try:
                                m.__exit__(None, None, None)
                            except Exception:
                                pass  # Prevent cleanup exceptions from masking the original error
                except Exception as e:
                    # In drop mode, function errors are application errors, not tracer failures.
                    if sampling_state is not None and sampling_state.mode == "drop":
                        raise
                    # If the wrapped function error was already logged, propagate cleanly.
                    if getattr(e, "_eztrace_logged", False):
                        raise
                    # Fallback for catastrophic tracer setup failures only.
                    _print_trace_failure(func, e)
                    raise
                finally:
                    try:
                        if token is not None:
                            Setup.decrement_level()
                            tracing_active.reset(token)
                        if redaction_token is not None:
                            _active_redaction.reset(redaction_token)
                        if tracing_token is not None:
                            _currently_tracing.reset(tracing_token)
                        if stack_token is not None:
                            _call_stack_ids.reset(stack_token)
                    except Exception:
                        pass  # Last-resort exception handling
                    if sampling_state is not None:
                        _finalize_sampling_scope(
                            sampling_state,
                            sampling_token,
                            sampling_root_scope,
                            duration=trace_duration,
                            had_error=trace_had_error,
                        )

            # Mark as wrapped
            setattr(wrapper, _TRACED_ATTRIBUTE, True)
            return wrapper
    return decorator
