"""A raw cursor inside a secret must return the full mask, not a fragment."""

import pytest

from agent.redact import redact_sensitive_text
from agent.redact_paging import redaction_safe_bounds


@pytest.mark.parametrize("text, secret", [
    ("docker login site --password {0} next", "opaque-login-value"),
    ("https://hooks." + "slack.com/services/T01234/B01234/{0} more", "Xy34567890" * 3),
    ("show {0}\npublic", "sk-" + "a" * 15 + "\x1b[31m" + "b" * 18),
])
def test_evidence_cuts_use_the_full_upstream_mask(text, secret):
    text = text.format(secret)
    left = text.index(secret)
    right = left + len(secret)
    expected = redact_sensitive_text(text, force=True)
    assert secret not in expected
    for pos in (left + 1, (left + right) // 2, right - 1):
        start, end, page = redaction_safe_bounds(text, pos, pos + 1)
        assert start <= left and end >= right
        assert text[:start] + page + text[end:] == expected


@pytest.mark.parametrize("registry", ["vault", "secret_source"])
def test_evidence_exact_masks_use_only_the_active_profile(tmp_path, monkeypatch, registry):
    from agent import redact_secret_sources, redact_vault_values
    from hermes_constants import reset_hermes_home_override, set_hermes_home_override

    monkeypatch.setattr(redact_vault_values, "_VAULT_REDACTION_VALUES", {})
    monkeypatch.setattr(redact_secret_sources, "_VALUES_BY_HOME", {})
    secret = "opaqueProfileOnlyValue47"
    text = "https://" + secret + "@example.invalid/path"
    for home in (tmp_path / "owner", tmp_path / "other"):
        scope = set_hermes_home_override(home)
        try:
            if home.name == "owner":
                if registry == "vault":
                    redact_vault_values.register_vault_redaction_value(secret)
                else:
                    redact_secret_sources.publish_secret_source_values(home, {"DB_PASSWORD": secret})
            start, end, page = redaction_safe_bounds(text, 9, 10)
            assert (start, end) == (8, 8 + len(secret))
            assert text[:start] + page + text[end:] == redact_sensitive_text(text, force=True)
            assert (secret[:6] in page) == (home.name == "other")
        finally:
            reset_hermes_home_override(scope)


def test_repeated_public_text_between_multiline_masks_keeps_raw_offsets(monkeypatch):
    from agent import redact_vault_values as vault

    monkeypatch.setattr(vault, "_VAULT_REDACTION_VALUES", {})
    secret = "opaque field\nsecond opaque field"
    vault.register_vault_redaction_value(secret)
    bulk = "ordinary public line\n" * 3000
    text = secret + "\n" + bulk + secret
    for start in (len(secret) + 1, len(text) // 2):
        assert redaction_safe_bounds(text, start, start + 128) == (start, start + 128, text[start:start + 128])
