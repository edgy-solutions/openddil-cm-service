"""
Usage-meter declarations -- reads usage_meters.yaml, the file in which each
platform variant declares the usage meters that are read for its assets.

The file sits beside the ontology enumeration files:

    schema_version: 1
    variants:
      <platform_variant>:
        meters: ["count:rounds", "count:moves"]

A bad file raises UsageMetersLoadError instead of being read as "declares
nothing": a silent fallback would record episodes without the meters the
variant owes. The message says what is wrong and where (a position and the
Python type found) and never carries a value from the file or the folder
path, because both can hold things that do not belong in a log.
"""
from __future__ import annotations

import stat
from pathlib import Path

import yaml

FILE_NAME = "usage_meters.yaml"

# The meter kinds, in the order they are listed everywhere.
KINDS = ("count:rounds", "count:moves", "duration:emitting")


class UsageMetersLoadError(RuntimeError):
    """Raised when the usage-meter declarations are missing or invalid."""


class UsageMeters:
    """The declarations: platform variant -> the meter kinds it declares.
    Immutable after construction."""

    __slots__ = ("_by_variant",)

    def __init__(self, by_variant: dict[str, tuple[str, ...]]) -> None:
        ordered = {
            variant: tuple(k for k in KINDS if k in set(kinds))
            for variant, kinds in by_variant.items()
        }
        object.__setattr__(self, "_by_variant", ordered)

    def __setattr__(self, name, value):
        raise AttributeError("UsageMeters is immutable")

    def meters_for(self, variant: str) -> tuple[str, ...] | None:
        """The variant's kinds in KINDS order; () when it lists none; None
        when the variant is not in the file."""
        return self._by_variant.get(variant)

    def variants(self) -> tuple[str, ...]:
        return tuple(sorted(self._by_variant))

    def in_file_order(self) -> tuple[str, ...]:
        """The variants in the order the file lists them, so that a message
        can say which entry it means without carrying the entry's name."""
        return tuple(self._by_variant)


class _UniqueKeyLoader(yaml.SafeLoader):
    """A safe loader that refuses a repeated key in any mapping."""

    def construct_mapping(self, node, deep=False):
        if isinstance(node, yaml.MappingNode):
            self.flatten_mapping(node)
            seen = set()
            for key_node, _ in node.value:
                try:
                    key = self.construct_object(key_node, deep=True)
                    hash(key)
                except Exception:
                    continue  # the base class reports it
                if key in seen:
                    mark = key_node.start_mark
                    raise UsageMetersLoadError(
                        f"{FILE_NAME}: repeated mapping key at line "
                        f"{mark.line + 1}, column {mark.column + 1}"
                    )
                seen.add(key)
        return super().construct_mapping(node, deep=deep)


def _where(mark) -> str:
    if mark is None:
        return "unknown position"
    return f"line {mark.line + 1}, column {mark.column + 1}"


def _parse(text: str):
    try:
        return yaml.load(text, Loader=_UniqueKeyLoader)  # noqa: S506 (safe)
    except UsageMetersLoadError:
        raise
    except yaml.YAMLError as exc:
        mark = getattr(exc, "problem_mark", None)
        raise UsageMetersLoadError(
            f"{FILE_NAME}: not valid YAML at {_where(mark)}"
        ) from None
    except Exception:
        raise UsageMetersLoadError(f"{FILE_NAME}: not valid YAML") from None


def _read_text(folder) -> str:
    root = Path(folder)
    try:
        is_dir = root.is_dir()
    except OSError:
        is_dir = False
    if not is_dir:
        raise UsageMetersLoadError("usage meters folder: not a directory")
    path = root / FILE_NAME
    try:
        st = path.stat()
    except FileNotFoundError:
        raise UsageMetersLoadError(f"{FILE_NAME}: file not found") from None
    except OSError:
        raise UsageMetersLoadError(f"{FILE_NAME}: cannot be read") from None
    if not stat.S_ISREG(st.st_mode):
        raise UsageMetersLoadError(f"{FILE_NAME}: not a regular file")
    try:
        raw = path.read_bytes()
    except OSError:
        raise UsageMetersLoadError(f"{FILE_NAME}: cannot be read") from None
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        raise UsageMetersLoadError(f"{FILE_NAME}: not valid UTF-8") from None


def _type(x) -> str:
    return type(x).__name__


def load(folder) -> UsageMeters:
    """Read usage_meters.yaml from folder. Raises UsageMetersLoadError."""
    doc = _parse(_read_text(folder))
    if not isinstance(doc, dict):
        raise UsageMetersLoadError(
            f"{FILE_NAME}: top level is not a mapping (found {_type(doc)})")
    if set(doc) != {"schema_version", "variants"}:
        raise UsageMetersLoadError(
            f"{FILE_NAME}: top level keys are not exactly schema_version "
            "and variants")
    version = doc["schema_version"]
    if isinstance(version, bool) or not isinstance(version, int) or version != 1:
        raise UsageMetersLoadError(
            f"{FILE_NAME}: schema_version is not the integer 1 "
            f"(found {_type(version)})")
    variants = doc["variants"]
    if not isinstance(variants, dict):
        raise UsageMetersLoadError(
            f"{FILE_NAME}: variants is not a mapping (found {_type(variants)})")
    if not variants:
        # A file that declares nothing is refused like any other bad file:
        # installed, it would turn every usage into not_read, and a file
        # emptied by mistake looks the same.
        raise UsageMetersLoadError(f"{FILE_NAME}: variants lists no variant")
    out: dict[str, tuple[str, ...]] = {}
    for n, (name, entry) in enumerate(variants.items(), start=1):
        where = f"variants entry {n}"
        if not isinstance(name, str) or not name:
            raise UsageMetersLoadError(
                f"{FILE_NAME}: {where}: variant key is not a non-empty "
                f"string (found {_type(name)})")
        if not isinstance(entry, dict) or set(entry) != {"meters"}:
            raise UsageMetersLoadError(
                f"{FILE_NAME}: {where}: value is not a mapping with exactly "
                f"the key meters (found {_type(entry)})")
        meters = entry["meters"]
        if not isinstance(meters, list):
            raise UsageMetersLoadError(
                f"{FILE_NAME}: {where}: meters is not a list "
                f"(found {_type(meters)})")
        seen: set[str] = set()
        for m, kind in enumerate(meters, start=1):
            at = f"{where}, meters item {m}"
            if not isinstance(kind, str) or kind not in KINDS:
                raise UsageMetersLoadError(
                    f"{FILE_NAME}: {at}: not a known meter kind "
                    f"(found {_type(kind)})")
            if kind in seen:
                raise UsageMetersLoadError(
                    f"{FILE_NAME}: {at}: meter kind listed twice")
            seen.add(kind)
        out[name] = tuple(meters)
    return UsageMeters(out)


def check_variants_are_held(declarations: UsageMeters, held) -> None:
    """Refuse declarations that list a variant no held baseline carries.

    `held` is the platform variants of the baselines the service holds.
    The names are compared exactly. An entry for a variant with no held
    baseline is most likely a misspelt name, and the variant it was meant
    for would then be read as not listed for as long as the service runs,
    so the whole file is refused instead.

    The other direction is not an error: a held baseline with no entry is
    a variant the file does not list.

    The message gives each entry's place in the file, as the other
    messages here do, and never its name.
    """
    known = set(held)
    places = [
        f"variants entry {n}"
        for n, variant in enumerate(declarations.in_file_order(), start=1)
        if variant not in known
    ]
    if places:
        raise UsageMetersLoadError(
            f"{FILE_NAME}: no held baseline has the platform variant of: "
            f"{', '.join(places)} ({len(known)} baseline variant(s) held)")
