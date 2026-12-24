"""Map raw evidence cursors to fully redacted pages without revealing partial secrets."""

import re
from difflib import SequenceMatcher
from itertools import accumulate, chain

from agent import redact


def _slice_scalar_spans(text: str):
    """Keep the fork's scalar cursor boundaries, using the current profile and live matchers."""
    from agent import redact_control_split as split, redact_headers as headers, redact_vault_values as vault
    from agent.redact_secret_sources import secret_source_values
    from hermes_constants import hermes_home_key

    values = vault.vault_values(vault.vault_scope())
    for value in chain(values, secret_source_values(hermes_home_key())):
        at = text.find(value)
        while at >= 0:
            yield at, at + len(value)
            at = text.find(value, at + 1)

    if redact._has_known_prefix_substring(text):
        for m in split._iter_with_swallowed(redact._PREFIX_SUB_RE, text):
            if not redact._is_glued_identifier(m):
                yield m.span(1)
        if split._CONTROL_CHARS_RE.search(text) or "\x9b" in text:
            shadow, noise, indices = split._strip_shadow(text)
            for pattern, skip in ((redact._PREFIX_RE, None), (redact._PREFIX_SUB_RE, redact._is_glued_identifier)):
                for left, right, _ in split._candidate_spans(text, shadow, noise, indices, pattern, redact._PREFIX_RE, skip):
                    yield left, right

    if "://" in text:
        for m in redact._URL_BARE_TOKEN_RE.finditer(text):
            yield m.span(2)  # never make the public host/path part of the credential
    for enabled, patterns in (
        ("=" in text, (redact._ENV_ASSIGN_RE,)),
        ("=" in text and "://" not in text, (redact._ENV_ASSIGN_LOWER_RE,)),
        ("=" in text and "://" not in text and redact._CFG_SECRET_WORD_RE.search(text), (redact._CFG_DOTTED_RE, redact._CFG_ANCHORED_RE)),
        (":" in text and "://" not in text, (redact._YAML_ASSIGN_RE,)),
        (":" in text, (redact._JSON_FIELD_RE, redact._PYTHON_REPR_FIELD_RE, headers._AUTH_HEADER_RE,
                       headers._SECRET_HEADER_INLINE_RE, redact._TELEGRAM_RE)),
        ("-----END" in text, (redact._PRIVATE_KEY_RE,)),
        ("://" in text, (redact._DB_CONNSTR_RE,)), ("eyJ" in text, (redact._JWT_RE,)),
        ("+" in text, (redact._SIGNAL_PHONE_RE,)), ("." in text, (redact._ZHIPU_API_KEY_RE,)),
    ):
        if enabled:
            for pattern in patterns:
                for m in pattern.finditer(text):
                    if redact.redact_sensitive_text(m[0], force=True) != m[0]:
                        yield m.span()


def _slice_edits(raw: str, rendered: str):
    if raw == rendered:
        return
    # Use equal fields as anchors, not individual characters: a 40k repeated
    # public value between two masks must stay pageable without a quadratic diff.
    sep = r'(&)' if "&" in raw and redact._FORM_BODY_RE.fullmatch(raw.strip()) else r"([\s&=:/@\"']+)"
    before, after = re.split(sep, raw), re.split(sep, rendered)
    a = list(accumulate(map(len, before), initial=0))
    b = list(accumulate(map(len, after), initial=0))
    if before[1::2] == after[1::2]:
        # Repeated public fields/lines are not interchangeable as raw cursors.
        changes = ((i, i + 1, i, i + 1) for i in range(0, len(before), 2) if before[i] != after[i])
    else:
        # SequenceMatcher drops popular anchors on long inputs. Split at a
        # real redaction-stable field boundary before diffing repetitive prose.
        if len(after) >= 200:
            cut = a[len(before) // 2]
            if 0 < cut < len(raw):
                first = redact.redact_sensitive_text(raw[:cut], force=True)
                last = redact.redact_sensitive_text(raw[cut:], force=True)
                if first + last == rendered:
                    yield from _slice_edits(raw[:cut], first)
                    for left, right, lo, hi in _slice_edits(raw[cut:], last):
                        yield cut + left, cut + right, len(first) + lo, len(first) + hi
                    return
        changes = ((i, j, k, n) for kind, i, j, k, n in SequenceMatcher(None, before, after).get_opcodes()
                   if kind != "equal")
    for i, j, k, n in changes:
        left, right, lo, hi = a[i], a[j], b[k], b[n]
        if redact._mask_token(raw[left:right]) == rendered[lo:hi]:
            yield left, right, lo, hi  # head and tail are part of the same scalar
            continue
        while left < right and lo < hi and raw[left] == rendered[lo]:
            left += 1
            lo += 1
        while left < right and lo < hi and raw[right - 1] == rendered[hi - 1]:
            right -= 1
            hi -= 1
        yield left, right, lo, hi


def redaction_safe_bounds(text: str, start: int, end: int) -> tuple[int, int, str]:
    """Expand a raw evidence page across masks; return only text from the full forced render."""
    rendered = redact.redact_sensitive_text(text, force=True)
    if start == 0 and end == len(text):
        return start, end, rendered
    if rendered == text:
        return start, end, rendered[start:end]

    edits = list(_slice_edits(text, rendered))
    spans = [(left, right) for left, right, _, _ in edits]
    spans.extend(_slice_scalar_spans(text))
    # A changed region can overlap a scalar, e.g. a vault value across URL userinfo.
    for left, right in sorted(spans, reverse=True):
        if left < start < right:
            start = left
    for left, right in sorted(spans):
        if left < end < right:
            end = right

    def project(pos):
        # An insertion at offset zero belongs to the first page, not its predecessor.
        return pos + sum((hi - lo) - (right - left) for left, right, lo, hi in edits if pos and right <= pos)

    return start, end, rendered[project(start):project(end)]
