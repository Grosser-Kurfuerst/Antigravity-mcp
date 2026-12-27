"""对外字段凭据阻断与人读控制字符转义。"""

from __future__ import annotations

import os
import unicodedata

SENSITIVE_ENV = "ANTIGRAVITY_CSRF_TOKEN"


def secret_token(env=None) -> str:
    source = os.environ if env is None else env
    value = source.get(SENSITIVE_ENV)
    return value if isinstance(value, str) and value else ""


def contains_secret(text, *, env=None) -> bool:
    if not isinstance(text, str):
        return False
    token = secret_token(env)
    return bool(token and token in text)


def public_text(value, *, env=None) -> str:
    """对外标题和摘要命中凭据时阻止返回，不将凭据替换成可见片段。"""
    if not isinstance(value, str):
        return ""
    if contains_secret(value, env=env):
        return ""
    return value


def shorten_public(value, max_chars: int, *, env=None) -> str:
    text = public_text(value, env=env)
    if len(text) > max_chars:
        return text[:max_chars] + "…"
    return text


def sanitize_data(value, *, env=None):
    """递归阻断业务数据中的凭据；完整正文已在观察阶段判为不确定。"""
    token = secret_token(env)
    if not token:
        return value
    if isinstance(value, str):
        return "" if token in value else value
    if isinstance(value, list):
        return [sanitize_data(item, env=env) for item in value]
    if isinstance(value, dict):
        return {key: sanitize_data(item, env=env) for key, item in value.items()}
    return value


def safe_human_text(value) -> str:
    text = str(value)
    out: list[str] = []
    for ch in text:
        code = ord(ch)
        if code < 0x20 or code == 0x7F or 0x80 <= code <= 0x9F:
            out.append(f"\\x{code:02x}" if code <= 0xFF else f"\\u{code:04x}")
            continue
        if unicodedata.category(ch) in ("Cf", "Cs", "Co", "Cn"):
            out.append(f"\\u{code:04x}")
            continue
        out.append(ch)
    return "".join(out)
