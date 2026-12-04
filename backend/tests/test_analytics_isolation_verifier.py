from pathlib import Path
import runpy


_SCRIPT = (
    Path(__file__).resolve().parents[1]
    / "scripts"
    / "verify_analytics_service_isolation.py"
)
_FORBIDDEN_NAMES = runpy.run_path(str(_SCRIPT))["_forbidden_environment_names"]


def test_environment_verifier_detects_database_and_credential_names_only():
    raw = (
        b"PATH=/usr/bin\0"
        b"DATABASE_URL=postgres://user:private-value@localhost/db\0"
        b"PGPASSWORD=another-private-value\0"
        b"APP_SECRET=do-not-print-this\0"
        b"LOG_LEVEL=INFO\0"
    )

    names = _FORBIDDEN_NAMES(raw)

    assert names == ("APP_SECRET", "DATABASE_URL", "PGPASSWORD")
    assert all("private-value" not in name for name in names)
    assert all("do-not-print-this" not in name for name in names)


def test_environment_verifier_allows_non_secret_runtime_environment():
    raw = b"PATH=/usr/bin\0HOME=/opt/algo\0LANG=C.UTF-8\0LOG_LEVEL=INFO\0"

    assert _FORBIDDEN_NAMES(raw) == ()


def test_environment_verifier_handles_malformed_entries_and_non_utf8_names():
    raw = b"NO_EQUALS\0\xffTOKEN=value\0EMPTY=\0"

    assert _FORBIDDEN_NAMES(raw) == ("\ufffdTOKEN",)
