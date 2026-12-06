"""Guard the FastAPI/OpenTelemetry dependency combination used by the app."""

from importlib import metadata


def _release_tuple(version: str) -> tuple[int, ...]:
    """Parse the numeric release prefix without requiring packaging at runtime."""
    parts: list[int] = []
    for component in version.split("."):
        digits = "".join(character for character in component if character.isdigit())
        if not digits:
            break
        parts.append(int(digits))
    return tuple(parts)


def test_opentelemetry_api_resolves_to_fastapi_compatible_range() -> None:
    """Prevent dependency resolution from reintroducing the observed 1.46 logger break."""
    installed = metadata.version("opentelemetry-api")
    release = _release_tuple(installed)

    assert release >= (1, 44), f"Unexpectedly old opentelemetry-api: {installed}"
    assert release < (1, 46), (
        "FastAPI 0.165.x telemetry is incompatible with opentelemetry-api "
        f"1.46.0+ in the current application: resolved {installed}"
    )
