"""Backend selection for database-independent graph operations."""

from collections.abc import Mapping

from ..utils.exceptions import ConfigurationError

_ALIASES = {
    "nebulagraph": "nebula",
    "nebula_graph": "nebula",
    "amazon_neptune": "neptune",
    "apache_age": "age",
}
_DIALECTS = {"neo4j", "nebula", "falkordb", "neptune", "age"}


def canonical_dialect(value):
    if not isinstance(value, str) or not value.strip():
        raise ConfigurationError("graph_db.dialect must be a nonempty string")
    value = value.strip().lower()
    return _ALIASES.get(value, value)


def select_graph_config(settings, override=None):
    """Read legacy flat or dialect-specific profiles without mixing credentials."""
    if not isinstance(settings, Mapping):
        raise ConfigurationError("graph_db must be a mapping")
    choices = [settings[k] for k in ("dialect", "backend") if settings.get(k)]
    if not override and len({canonical_dialect(v) for v in choices}) > 1:
        raise ConfigurationError("graph_db.dialect and graph_db.backend disagree")
    selected = canonical_dialect(override or (choices[0] if choices else "neo4j"))
    common = {
        k: v
        for k, v in settings.items()
        if k not in {"dialect", "backend", "path", *_DIALECTS, *_ALIASES}
    }
    profiles = [
        v
        for k, v in settings.items()
        if k in _DIALECTS | _ALIASES.keys() and canonical_dialect(k) == selected
    ]
    if len(profiles) > 1 or any(not isinstance(v, Mapping) for v in profiles):
        raise ConfigurationError(
            f"Provide exactly one mapping for graph dialect {selected!r}"
        )
    if profiles:
        profile = dict(profiles[0])
        if {"dialect", "backend", "path"} & profile.keys():
            raise ConfigurationError(
                "Backend profiles cannot override the selected dialect"
            )
        common.update(profile)
    if "password_env" in common:
        import os

        name = common.pop("password_env")
        if not isinstance(name, str) or name not in os.environ:
            raise ConfigurationError(
                "The configured graph password environment variable is not set"
            )
        common["password"] = os.environ[name]
    return selected, common
