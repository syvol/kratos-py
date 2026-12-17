"""HTTP path template substitution and query builder matching go-kratos/transport/http/path.go."""

from __future__ import annotations

import re
import urllib.parse
from collections.abc import Sequence
from typing import Any

from kratos.encoding import form_codec

PATH_TEMPLATE_PARAM_RE = re.compile(r"\{([.\w]+)(=[^{}]*)?\}")

# Safe characters in URL path segments (preserves '/' for wildcard resource names like books/*)
_PATH_PARAM_SAFE = "/:@-._~!$&'()*+,;="


def _omit_query_params(values: dict[str, list[str]], fields: Sequence[str]) -> None:
    for field in fields:
        if not field:
            continue
        values.pop(field, None)
        prefix = f"{field}."
        for key in list(values.keys()):
            if key.startswith(prefix):
                del values[key]


def build_path(
    path_template: str,
    msg: Any,
    *,
    query_params: bool = False,
    omit_fields: Sequence[str] = (),
) -> str:
    """Build an HTTP request path (+ optional query string) from path_template and msg."""
    if msg is None:
        return path_template

    encoded = form_codec.encode_values(msg)
    path_params: set[str] = set()
    path = path_template

    if "{" in path_template:

        def _replace(match: re.Match[str]) -> str:
            key = match.group(1)
            path_params.add(key)
            vals = encoded.get(key)
            raw_val = vals[0] if vals else ""
            return urllib.parse.quote(raw_val, safe=_PATH_PARAM_SAFE)

        path = PATH_TEMPLATE_PARAM_RE.sub(_replace, path_template)

    if not query_params:
        fm_query = form_codec.encode_field_mask(msg)
        if fm_query:
            return f"{path}?{fm_query}"
        return path

    if encoded:
        for key in path_params:
            encoded.pop(key, None)
        _omit_query_params(encoded, omit_fields)
        pairs = [(k, v) for k, vals in encoded.items() for v in vals]
        if pairs:
            qs = urllib.parse.urlencode(pairs)
            if qs:
                return f"{path}?{qs}"
    return path


__all__ = ["PATH_TEMPLATE_PARAM_RE", "build_path"]
