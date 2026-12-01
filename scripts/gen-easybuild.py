#!/usr/bin/env python3
from __future__ import annotations

import argparse
import difflib
import functools
import io
import json
import operator
import os
import platform
import re
import sys
import tarfile
import tomllib
import urllib.request
import zipfile
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path, PurePosixPath
from typing import NamedTuple, TypeAlias

from easybuild.framework.easyconfig.easyconfig import (
    EasyConfig,
    get_toolchain_hierarchy,
)
from easybuild.tools.modules import modules_tool
from easybuild.tools.options import set_up_configuration
from easybuild.tools.robot import search_easyconfigs
from easybuild.tools.toolchain.utilities import search_toolchain
from easybuild.tools.utilities import quote_py_str
from packaging.markers import Marker
from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import NormalizedName, canonicalize_name, parse_wheel_filename
from packaging.version import Version

PLATFORMS = ("x86_64", "aarch64")
TOOLCHAIN = "gfbf"
ROOT = Path(__file__).resolve().parent.parent

EbValue: TypeAlias = (
    str | tuple["EbValue", ...] | list["EbValue"] | dict[str, "EbValue"]
)
Extension: TypeAlias = tuple[str, str] | tuple[str, str, dict[str, list[str] | str]]


parser = argparse.ArgumentParser(
    description="Generate an EasyBuild recipe for StreamFlow on EESSI."
)
parser.add_argument(
    "--exclude",
    action="append",
    default=[],
    metavar="PACKAGE",
    help="Package (PyPI name) to keep out of EESSI modules and always build "
    "as an extension at its pinned version; repeat for multiple entries.",
)


class Wheel(NamedTuple):
    url_dir: str
    filename: str
    sha256: str

    @classmethod
    def from_url(cls, url: str, sha256: str) -> Wheel:
        return cls(*url.rsplit("/", 1), sha256)

    @property
    def url(self) -> str:
        return f"{self.url_dir}/{self.filename}"


def _active_runtime_packages(uvlock: dict, env: dict[str, str]) -> dict[str, dict]:
    """Transitive runtime dependencies drawn from ``uv.lock``"""
    deps = {p["name"]: p for p in uvlock["package"]}
    pending = [
        *deps["streamflow"]["dependencies"],
        *deps["streamflow"]["optional-dependencies"]["report"],
    ]
    closure: dict[str, dict] = {}
    while pending:
        dependency = pending.pop()
        name = dependency["name"]
        marker = Marker(dependency["marker"]) if "marker" in dependency else None
        if name not in closure and (marker is None or marker.evaluate(env)):
            closure[name] = deps[name]
            pending.extend(closure[name].get("dependencies", []))
    return closure


def _build_requirements(name: str, version: str) -> list[Requirement]:
    """Build-system requirements of package's sdist."""
    sdist = next(
        (f for f in _pypi(name, version)["urls"] if f["packagetype"] == "sdist"), None
    )
    if sdist is None:
        return []
    try:
        archive = tarfile.open(
            fileobj=io.BytesIO(urllib.request.urlopen(sdist["url"], timeout=60).read())
        )
    except OSError as e:
        print(f"warning: cannot inspect {name} {version} sdist ({e})", file=sys.stderr)
        return []
    with archive:
        member = next(
            (
                m
                for m in archive
                if len(PurePosixPath(m.name).parts) == 2
                and PurePosixPath(m.name).name == "pyproject.toml"
            ),
            None,
        )
        if member is None:
            return [Requirement("setuptools")]
        pyproject = tomllib.load(archive.extractfile(member))
    requires = pyproject.get("build-system", {}).get("requires", ["setuptools"])
    return [Requirement(r) for r in requires]


def _bundle_extensions(easyconfig: Path) -> dict[NormalizedName, str]:
    """Map the extensions of an EasyConfig bundle to their versions."""
    names: dict[NormalizedName, str] = {}
    for ext in EasyConfig(easyconfig, validate=False)["exts_list"]:
        match ext:
            case str():
                names.setdefault(canonicalize_name(ext), "")
            case (name, version, *_):
                names.setdefault(canonicalize_name(name), version)
    return names


def _classify_eessi_deps(
    closure: dict[str, dict],
    python_exts: dict[NormalizedName, str],
    pypi_exts: dict[NormalizedName, str],
    scipy_names: set[NormalizedName],
    env: dict[str, str],
    exclude: set[NormalizedName],
) -> tuple[set[str], dict[str, tuple[str, str]], bool]:
    """Partition the runtime closure into EESSI-satisfied vs. still-to-build packages."""
    excluded = set(map(canonicalize_name, exclude))
    built = {n for n in closure if canonicalize_name(n) not in scipy_names}
    available: dict[NormalizedName, tuple[str, str | None]] = {
        name: (version, None) for name, version in python_exts.items()
    }
    for name in built:
        if version := pypi_exts.get(canonicalize_name(name)):
            available[name] = (version, "bundle")
        if module := _find_module(name):
            available[name] = (module[1], module[0])

    requirements = {
        name: _requirements(_pypi(name, closure[name]["version"]), env)
        for name in built
    }

    def specifiers_on(name: str) -> SpecifierSet:
        return functools.reduce(
            operator.and_,
            (
                requirement.specifier
                for source in built
                for requirement in requirements[source]
                if canonicalize_name(requirement.name) == canonicalize_name(name)
            ),
            SpecifierSet(),
        )

    modules: dict[str, tuple[str, str]] = {}
    uses_pypi_bundle = False
    while provided := [
        name
        for name, (version, _) in available.items()
        if name in built
        and canonicalize_name(name) not in excluded
        and specifiers_on(name).contains(Version(version))
    ]:
        for name in provided:
            built.discard(name)
            version, provider = available[name]
            if provider == "bundle":
                uses_pypi_bundle = True
            elif provider:
                modules[name] = (provider, version)
                for ext_name, ext_version in _module_extensions(provider).items():
                    available.setdefault(ext_name, (ext_version, None))
    return built, modules, uses_pypi_bundle


@functools.cache
def _easyconfigs(software: str) -> tuple[tuple[Path, EasyConfig], ...]:
    """Return the easyconfigs for stable versions found on the robot path."""
    found = []
    for hit in search_easyconfigs(
        rf"^{re.escape(software)}-.*\.eb$", terse=True, print_result=False
    ):
        with suppress(Exception):
            easyconfig = EasyConfig(hit, validate=False)
            if canonicalize_name(easyconfig["name"]) == canonicalize_name(
                software
            ) and _is_stable(easyconfig["version"]):
                found.append((Path(hit), easyconfig))
    return tuple(found)


def _environment(python_version: str) -> dict[str, str]:
    """PEP 508 environment markers for the target platform."""
    version = Version(python_version)
    subdir = os.environ.get("EESSI_SOFTWARE_SUBDIR")
    return {
        "implementation_name": "cpython",
        "os_name": "posix",
        "platform_machine": subdir.split("/", 1)[0] if subdir else platform.machine(),
        "platform_python_implementation": "CPython",
        "platform_system": "Linux",
        "python_full_version": python_version,
        "python_version": f"{version.major}.{version.minor}",
        "sys_platform": "linux",
        "extra": "report",
    }


def _extension(
    name: str,
    version: str,
    python_tag: str,
    wheels: list[Wheel],
    modulename: str | None,
) -> Extension:
    """Render the EasyBuild extension entry for ``name`` from its best wheel per platform."""
    best = []
    for arch in PLATFORMS:
        if not (
            candidates := [
                (key, w)
                for w in wheels
                if (key := _wheel_fit(w, python_tag, arch)) is not None
            ]
        ):
            return name, version
        best.append(min(candidates, key=lambda c: c[0])[1])
    templates = {
        w.filename.replace(a, "%(arch)s") for w, a in zip(best, PLATFORMS, strict=True)
    }
    if len({w.filename for w in best}) == 1:
        options: dict[str, list[str] | str] = {
            "source_urls": [best[0].url_dir],
            "sources": [best[0].filename],
            "checksums": [best[0].sha256],
        }
    elif len(templates) == 1:
        options = {
            "source_urls": list(dict.fromkeys(w.url_dir for w in best)),
            "sources": list(templates),
            "checksums": [{w.filename: w.sha256 for w in best}],
        }
    else:
        return name, version
    if modulename:
        options["modulename"] = modulename
    return name, version, options


def _find_easyconfig(software: str) -> tuple[Path, str]:
    """Newest easyconfig on the newest matching toolchain."""
    for toolchain in _toolchain_hierarchy():
        if candidates := [
            (path, easyconfig["version"])
            for path, easyconfig in _easyconfigs(software)
            if (easyconfig["toolchain"]["name"], easyconfig["toolchain"]["version"])
            == toolchain
        ]:
            return max(candidates, key=lambda c: Version(c[1]))
    sys.exit(f"error: no {software} easyconfig found in robot path")


@functools.cache
def _find_module(software: str) -> tuple[str, str] | None:
    """Newest ``(name, version)`` tuple on a compatible toolchain."""
    for name in [software, software.replace("-", "."), f"{software}.py"]:
        if module := max(
            [
                (easyconfig["name"], easyconfig["version"])
                for _, easyconfig in _easyconfigs(name)
                if not easyconfig["toolchain"]["name"]
                or (easyconfig["toolchain"]["name"], easyconfig["toolchain"]["version"])
                in _hierarchy_toolchains()
            ],
            key=lambda c: Version(c[1]),
            default=None,
        ):
            return module
    return None


def _is_stable(version: str) -> bool:
    """Check whether ``version`` is a stable release."""
    parsed = Version(version)
    return not (
        parsed.is_prerelease
        or parsed.is_postrelease
        or parsed.is_devrelease
        or parsed.local is not None
    )


@functools.cache
def _module_extensions(module: str) -> dict[NormalizedName, str]:
    """Names and versions bundled in a module's ``exts_list``."""
    try:
        path, _ = _find_easyconfig(module)
        return _bundle_extensions(path)
    except SystemExit:
        return {}


@functools.cache
def _pypi(name: str, version: str = "") -> dict:
    """Retrieve PyPI JSON metadata for a module."""
    path = f"{name}/{version}" if version else name
    return json.loads(
        urllib.request.urlopen(f"https://pypi.org/pypi/{path}/json", timeout=60).read()
    )


def _render_easyconfig(groups: list[dict[str, EbValue]]) -> str:
    """Render groups of ``key = value`` parameters, separated by blank lines."""
    return (
        "\n\n".join(
            "\n".join(
                f"{key} = {value if key == 'software_license' else _render_value(value)}"
                for key, value in group.items()
            )
            for group in groups
        )
        + "\n"
    )


def _render_extension(package: dict, python_tag: str) -> Extension:
    """Render the EasyBuild extension entry for a package."""
    wheels = [
        Wheel.from_url(w["url"], w["hash"].removeprefix("sha256:"))
        for w in package.get("wheels", [])
    ]
    modulename = None
    if wheels:
        try:
            archive = zipfile.ZipFile(
                io.BytesIO(urllib.request.urlopen(wheels[0].url, timeout=60).read())
            )
        except (OSError, zipfile.BadZipFile):
            pass
        else:
            with archive:
                paths = [PurePosixPath(n) for n in archive.namelist()]
                top_level = next((p for p in paths if p.name == "top_level.txt"), None)
                if top_level is not None:
                    modules = archive.read(str(top_level)).decode().split()
                else:
                    modules = sorted(
                        {
                            p.parts[0]
                            for p in paths
                            if len(p.parts) > 1
                            and not p.parts[0].startswith(("_", "."))
                            and not p.parts[0].endswith((".dist-info", ".data"))
                        }
                    )
            modulename = next(
                (
                    m
                    for m in modules
                    if not m.startswith("_") and not m.endswith("__mypyc")
                ),
                None,
            )
    if modulename == package["name"].replace("-", "_"):
        modulename = None
    return _extension(
        package["name"], package["version"], python_tag, wheels, modulename
    )


def _render_value(value: EbValue, indent: int = 0) -> str:
    """Render a plain Python value in EasyBuild's easyconfig style."""
    pad = " " * indent
    inner = " " * (indent + 4)
    match value:
        case str():
            return quote_py_str(value)
        case tuple():
            return f"({', '.join(_render_value(v, indent) for v in value)})"
        case [] | [str()]:
            return f"[{', '.join(map(_render_value, value))}]"
        case list():
            items = "".join(f"{inner}{_render_value(v, indent + 4)},\n" for v in value)
            return f"[\n{items}{pad}]"
        case dict():
            items = "".join(
                f"{inner}{quote_py_str(k)}: {_render_value(v, indent + 4)},\n"
                for k, v in value.items()
            )
            return f"{{\n{items}{pad}}}"


def _requirements(pypi_data: dict, env: dict[str, str]) -> list[Requirement]:
    """Requirements of a PyPI release whose markers hold in ``env``."""
    return [
        requirement
        for requirement in map(Requirement, pypi_data["info"]["requires_dist"] or [])
        if requirement.marker is None or requirement.marker.evaluate(env)
    ]


def _resolve_build_backends(
    requirements: Iterable[Requirement],
    provided: dict[NormalizedName, str],
    known: dict[NormalizedName, Extension],
    env: dict[str, str],
    python_tag: str,
) -> tuple[dict[NormalizedName, Extension], dict[NormalizedName, tuple[str, str]]]:
    """Resolve build requirements to extensions or EESSI modules."""
    specifiers: dict[NormalizedName, SpecifierSet] = {}
    for requirement in requirements:
        name = canonicalize_name(requirement.name)
        specifiers[name] = specifiers.get(name, SpecifierSet()) & requirement.specifier
    extensions: dict[NormalizedName, Extension] = {}
    modules: dict[NormalizedName, tuple[str, str]] = {}
    visited: set[NormalizedName] = set()

    def resolve(
        name: NormalizedName, specifier: SpecifierSet, *, required: bool
    ) -> None:
        if name in visited:
            return
        if version := provided.get(name):
            if not required or specifier.contains(Version(version)):
                return
        if (module := _find_module(name)) and specifier.contains(Version(module[1])):
            modules.setdefault(name, module)
            return
        visited.add(name)
        for dependency in sorted(
            {canonicalize_name(r.name) for r in _requirements(_pypi(name), env)}
        ):
            resolve(dependency, SpecifierSet(), required=False)
        if name in known:
            extensions[name] = known[name]
            return
        version = max(
            specifier.filter(
                [
                    v
                    for v, files in _pypi(name)["releases"].items()
                    if files and _is_stable(v)
                ]
            ),
            key=Version,
        )
        if not (
            wheels := [
                Wheel.from_url(f["url"], f["digests"]["sha256"])
                for f in _pypi(name, version)["urls"]
                if f["packagetype"] == "bdist_wheel"
            ]
        ):
            print(
                f"warning: no Linux wheel for {name}; using the sdist", file=sys.stderr
            )
        extensions[name] = _extension(name, version, python_tag, wheels, None)

    for name, specifier in specifiers.items():
        resolve(name, specifier, required=True)
    return extensions, modules


@functools.cache
def _toolchain_hierarchy() -> list[tuple[str, str]]:
    """Resolves the hierarchy for the selected target toolchain."""
    if built := {
        parts[1]
        for module in modules_tool().available(TOOLCHAIN)
        if (parts := module.split("/"))
        and len(parts) == 2
        and parts[0] == TOOLCHAIN
        and not parts[1].startswith((".", "_"))
    }:
        if not (
            versions := [
                version
                for version in sorted(built, key=Version)
                if get_toolchain_hierarchy({"name": TOOLCHAIN, "version": version})
            ]
        ):
            sys.exit(
                f"error: none of the installed {TOOLCHAIN} toolchains resolves: {', '.join(sorted(built))}"
            )
    else:
        if not (
            found := [
                easyconfig["version"] for _, easyconfig in _easyconfigs(TOOLCHAIN)
            ]
        ):
            sys.exit(f"error: no {TOOLCHAIN} toolchain easyconfig found in robot path")
        versions = found
    return [
        (toolchain["name"], toolchain["version"])
        for toolchain in get_toolchain_hierarchy(
            {"name": TOOLCHAIN, "version": max(versions, key=Version)}
        )
    ]


@functools.cache
def _hierarchy_toolchains() -> set[tuple[str, str]]:
    """Toolchains accepted for an EESSI-provided package."""
    accepted = set(_toolchain_hierarchy())
    pending = list(accepted)
    while pending:
        name, version = pending.pop()
        for toolchain in _toolchain_dependencies(name, version):
            if toolchain not in accepted and search_toolchain(toolchain[0])[0]:
                accepted.add(toolchain)
                pending.append(toolchain)
    return accepted


@functools.cache
def _toolchain_dependencies(name: str, version: str) -> frozenset[tuple[str, str]]:
    """Dependency chain the EESSI toolchain is built on."""
    for _, easyconfig in _easyconfigs(name):
        if easyconfig["version"] != version:
            continue
        return frozenset(
            (dep["name"], dep["version"])
            for dep in easyconfig.dependencies(runtime_only=True)
            if dep["toolchain"]["name"] == "system"
        )
    return frozenset()


def _wheel_fit(wheel: Wheel, python_tag: str, arch: str) -> tuple[int, int] | None:
    """Sort wheels preferring pure-Python then exact tag. Return ``None`` if unusable."""
    metadata = parse_wheel_filename(wheel.filename)
    if not any(
        tag.platform == "any"
        or (
            tag.platform.startswith(("linux", "manylinux"))
            and tag.platform.endswith(f"_{arch}")
        )
        for tag in metadata[3]
    ):
        return None
    pure = any(
        tag.abi == "none" and tag.interpreter.startswith("py") and tag.platform == "any"
        for tag in metadata[3]
    )
    exact = any(
        tag.interpreter == python_tag or tag.abi == "abi3" for tag in metadata[3]
    )
    return (not pure, not exact)


def _write_patch(
    project: dict, relaxed: set[str], toolchain_version: str
) -> str | None:
    """Drop the exact-version pins from that would block EESSI-backed packages."""
    pinned = [*project["dependencies"], *project["optional-dependencies"]["report"]]
    modified = source = (ROOT / "pyproject.toml").read_text()
    for raw in pinned:
        requirement = Requirement(raw)
        if (
            canonicalize_name(requirement.name) in relaxed
            and requirement.marker is None
            and not requirement.extras
        ):
            modified = modified.replace(f'"{raw}"', f'"{requirement.name}"')
    if modified == source:
        return None
    patch_name = (
        f"StreamFlow-{project['version']}-{TOOLCHAIN}-{toolchain_version}"
        "-relax-pyproject-pins.patch"
    )
    Path(patch_name).write_text(
        "Relax the `==` version pins for dependencies EESSI already provides as\n"
        "modules, so pip does not try to reinstall them.\n\n"
        + "".join(
            difflib.unified_diff(
                source.splitlines(keepends=True),
                modified.splitlines(keepends=True),
                fromfile="a/pyproject.toml",
                tofile="b/pyproject.toml",
            )
        )
    )
    return patch_name


if __name__ == "__main__":
    args = parser.parse_args(sys.argv[1:])

    # Setup EasyBuild
    set_up_configuration(
        args=[
            "--terse",
            "--silence-hook-trigger",
            f"--robot-paths={Path(os.environ['EBROOTEASYBUILD']) / 'easybuild' / 'easyconfigs'}",
        ]
    )

    # Retrieve EESSI packages
    python_ec, python_version = _find_easyconfig("Python")
    pypi_bundle_ec, pypi_bundle_version = _find_easyconfig("Python-bundle-PyPI")
    scipy_bundle_ec, scipy_bundle_version = _find_easyconfig("SciPy-bundle")
    python_exts = _bundle_extensions(python_ec)
    pypi_bundle_exts = _bundle_extensions(pypi_bundle_ec)
    scipy_names = set(_bundle_extensions(scipy_bundle_ec))
    _, nodejs_version = _find_easyconfig("nodejs")

    # Load StreamFlow environment
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text())
    project = pyproject["project"]
    env = _environment(python_version)
    python_tag = "cp" + env["python_version"].replace(".", "")
    closure = _active_runtime_packages(
        tomllib.loads((ROOT / "uv.lock").read_text()), env
    )

    # Dependencies provided by EESSI
    built, eessi_modules, uses_pypi_bundle = _classify_eessi_deps(
        closure=closure,
        python_exts=python_exts,
        pypi_exts=pypi_bundle_exts,
        scipy_names=scipy_names,
        env=env,
        exclude=set(map(canonicalize_name, args.exclude)),
    )
    dependencies = {
        "Python": python_version,
        "nodejs": nodejs_version,
        **dict(eessi_modules.values()),
    }
    if uses_pypi_bundle:
        dependencies["Python-bundle-PyPI"] = pypi_bundle_version
    if closure.keys() & scipy_names:
        dependencies["SciPy-bundle"] = scipy_bundle_version

    # Extensions of the packages to build, falling back to the sdist
    packages = [p for name, p in closure.items() if name in built]
    with ThreadPoolExecutor() as pool:
        extensions = dict(
            zip(
                (canonicalize_name(p["name"]) for p in packages),
                pool.map(lambda p: _render_extension(p, python_tag), packages),
                strict=True,
            )
        )
        # Build backends needed by packages without wheels for every architecture
        sdist_requirements = pool.map(
            lambda p: _build_requirements(p["name"], p["version"]),
            [p for p in packages if len(extensions[canonicalize_name(p["name"])]) == 2],
        )
        build_requirements = [
            *map(Requirement, pyproject["build-system"]["requires"]),
            *(r for requirements in sdist_requirements for r in requirements),
        ]
    backend_extensions, backend_modules = _resolve_build_backends(
        build_requirements,
        {**python_exts, **pypi_bundle_exts},
        extensions,
        env,
        python_tag,
    )
    dependencies.update(backend_modules.values())

    # Extensions: build backends first, then the remaining packages
    exts_list = [
        *backend_extensions.values(),
        *(e for n, e in extensions.items() if n not in backend_extensions),
    ]
    streamflow_options: dict[str, list[str] | str] = {"sources": ["streamflow.tar.gz"]}
    toolchain_version = _toolchain_hierarchy()[-1][1]
    if patch := _write_patch(project, set(closure) - built, toolchain_version):
        streamflow_options["patches"] = [patch]
    exts_list.append(("streamflow", project["version"], streamflow_options))

    # Render EasyBuild configuration
    recipe_name = f"StreamFlow-{project['version']}-{TOOLCHAIN}-{toolchain_version}.eb"
    Path(recipe_name).write_text(
        _render_easyconfig(
            [
                {
                    "easyblock": "PythonBundle",
                    "name": "StreamFlow",
                    "version": project["version"],
                    "homepage": project["urls"].get("Homepage", ""),
                    "description": project["description"],
                    "toolchain": {"name": TOOLCHAIN, "version": toolchain_version},
                },
                {
                    "docurls": [*dict.fromkeys(project["urls"].values())],
                    "github_account": "alpha-unito",
                    "software_license": "Unknown",
                    "software_license_urls": [
                        "https://www.gnu.org/licenses/lgpl-3.0.html"
                    ],
                    "upstream_contacts": [project["authors"][0].get("email", "")],
                    "whatis": [f"Description: {project['description']}"],
                },
                {
                    "dependencies": [*dependencies.items()],
                    "installopts": "--no-deps",
                    "exts_list": exts_list,
                    "sanity_check_commands": [
                        (script, "version" if script == "streamflow" else "--version")
                        for script in sorted(project["scripts"])
                    ],
                    "moduleclass": "tools",
                },
            ]
        )
    )
