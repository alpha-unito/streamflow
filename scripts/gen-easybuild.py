#!/usr/bin/env python3
from __future__ import annotations

import difflib
import io
import json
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
from functools import cache
from pathlib import Path
from typing import NamedTuple, TypeAlias

from easybuild.framework.easyconfig.easyconfig import EasyConfig
from easybuild.tools import LooseVersion
from easybuild.tools.filetools import search_file
from easybuild.tools.modules import modules_tool
from easybuild.tools.options import set_up_configuration
from easybuild.tools.toolchain.toolchain import dependencies_for
from easybuild.tools.utilities import quote_py_str
from packaging.markers import Marker
from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import NormalizedName, canonicalize_name, parse_wheel_filename
from packaging.version import Version

ROOT = Path(__file__).resolve().parent.parent
TOOLCHAIN = "gfbf"
PATCH_NAME = "StreamFlow-relax-pyproject-pins.patch"
# Architectures a single generated easyconfig must serve; the ``exts_list``
# wheel sources are templated on these so the recipe is arch-agnostic.
ARCHES = ("x86_64", "aarch64")


EbValue: TypeAlias = (
    str | tuple["EbValue", ...] | list["EbValue"] | dict[str, "EbValue"]
)
Extension: TypeAlias = tuple[str, str] | tuple[str, str, dict[str, list[str] | str]]


class Wheel(NamedTuple):
    url_dir: str
    filename: str
    sha256: str

    @property
    def url(self) -> str:
        return f"{self.url_dir}/{self.filename}"


def applies(marker: str, env: dict[str, str]) -> bool:
    """Whether a PEP 508 marker holds in the target ``env`` (empty always does)."""
    return not marker or Marker(marker).evaluate(env)


def best_wheel(wheels: Iterable[Wheel], python_tag: str, arch: str) -> Wheel | None:
    ranked = [(wheel_rank(w.filename, python_tag, arch), w) for w in wheels]
    usable = [(rank, w) for rank, w in ranked if rank is not None]
    return min(usable, key=lambda r: r[0])[1] if usable else None


def bootstrap_backends(
    requirements: dict[NormalizedName, list[str]],
    provided: set[NormalizedName],
    locked: dict[NormalizedName, str],
    python_tag: str,
    env: dict[str, str],
    root: Path,
    toolchains: set[tuple[str, str]],
) -> tuple[dict[NormalizedName, Extension], dict[NormalizedName, tuple[str, str]]]:
    """Render build backends plus the runtime dependencies they need to import.

    Backends that StreamFlow locks anyway keep their locked version. Packages
    already ``provided`` by the bundle are not reinstalled as transitive deps.
    A backend the EESSI stack ships as an installed module at a compatible
    version is served by that module (returned so the caller can declare it as
    a dependency) instead of being built.
    """
    entries: dict[NormalizedName, Extension] = {}
    supplied: dict[NormalizedName, tuple[str, str]] = {}
    visited: set[NormalizedName] = set()

    def bootstrap(
        name: NormalizedName, specifiers: list[str], *, required: bool
    ) -> None:
        if name in visited or (not required and name in provided):
            return
        specifier_set = SpecifierSet(",".join(specifiers))
        if module := find_module_version(root, name, toolchains):
            if not specifiers or specifier_set.contains(Version(module[1])):
                if name not in supplied:
                    supplied[name] = module
                return
        version = locked.get(name) or max(
            (
                v
                for v, files in pypi(name)["releases"].items()
                if files and is_final(v) and Version(v) in specifier_set
            ),
            key=Version,
            default=None,
        )
        if version is None:
            print(
                f"warning: no version of build backend {name} matches "
                f"'{specifier_set}'; skipping",
                file=sys.stderr,
            )
            return
        visited.add(name)
        for dep in runtime_requirements(name, env):
            bootstrap(dep, [], required=False)
        wheels = [
            Wheel(f["url"].rsplit("/", 1)[0], f["filename"], f["digests"]["sha256"])
            for f in pypi(name, version)["urls"]
            if f["packagetype"] == "bdist_wheel"
        ]
        if not wheels:
            print(
                f"warning: no Linux wheel for {name}; using the sdist", file=sys.stderr
            )
        entries[name] = render_entry(name, version, python_tag, wheels, None)

    for name, specifiers in requirements.items():
        bootstrap(name, specifiers, required=True)
    return entries, supplied


def build_requirements(name: str, version: str) -> list[Requirement]:
    """``[build-system].requires`` of a release's sdist."""
    sdist = next(
        (f for f in pypi(name, version)["urls"] if f["packagetype"] == "sdist"), None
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
            (m for m in archive if re.fullmatch(r"[^/]+/pyproject\.toml", m.name)), None
        )
        if member is None:
            return [Requirement("setuptools")]
        pyproject = tomllib.load(archive.extractfile(member))
    requires = pyproject.get("build-system", {}).get("requires", ["setuptools"])
    return [Requirement(r) for r in requires]


def bundle_extensions(easyconfig: Path) -> dict[NormalizedName, str]:
    """Version of each extension in a bundle's ``exts_list`` (normalized name)."""
    names: dict[NormalizedName, str] = {}
    for ext in EasyConfig(easyconfig, validate=False)["exts_list"]:
        match ext:
            case str():
                names.setdefault(canonicalize_name(ext), "")
            case (name, version, *_):
                names.setdefault(canonicalize_name(name), version)
    return names


def dependency_closure(uvlock: dict, env: dict[str, str]) -> dict[str, dict]:
    """Locked packages in the runtime closure of StreamFlow (``report`` extra included)."""
    packages = {p["name"]: p for p in uvlock["package"]}
    pending = [
        *packages["streamflow"]["dependencies"],
        *packages["streamflow"]["optional-dependencies"]["report"],
    ]
    closure: dict[str, dict] = {}
    while pending:
        dep = pending.pop()
        if dep["name"] in closure or not applies(dep.get("marker", ""), env):
            continue
        closure[dep["name"]] = packages[dep["name"]]
        pending.extend(closure[dep["name"]].get("dependencies", []))
    return closure


def find_easyconfig(root: Path, software: str, toolchain: str) -> tuple[Path, str, str]:
    """Newest ``<software>-<ver>-<toolchain>-<tcver>.eb`` the stack provides.

    Candidates are located with EasyBuild's :func:`search_file` and parsed with
    :class:`EasyConfig`. Only easyconfigs whose toolchain is actually available
    in the loaded EESSI stack (checked through the module tool) are kept, so the
    result is one the stack really ships rather than the newest easyconfig the
    repository happens to bundle. Returns the path plus the software and
    toolchain versions.
    """
    stem = re.sub(r"[_-]", r"[_-]", software)
    _, hits = search_file([str(root)], rf"{stem}-", silent=True, terse=True)
    candidates = []
    for hit in hits:
        filename = Path(hit).name
        if not (software in filename and filename.endswith(".eb")):
            continue
        try:
            easyconfig = EasyConfig(hit, validate=False)
        except Exception:
            continue
        tc = easyconfig["toolchain"]
        if (
            easyconfig["name"] == software
            and tc["name"] == toolchain
            and modules_tool().exist([f'{tc["name"]}/{tc["version"]}'])[0]
            and is_final(easyconfig["version"])
        ):
            candidates.append((Path(hit), easyconfig["version"], tc["version"]))
    if not candidates:
        sys.exit(f"error: no {software} easyconfig on {toolchain} in {root}")
    return max(candidates, key=lambda c: (LooseVersion(c[2]), Version(c[1])))


def find_module_version(
    root: Path, software: str, toolchains: set[tuple[str, str]]
) -> tuple[str, str] | None:
    stem = re.sub(r"[_-]", r"[_-]", software)
    _, hits = search_file([str(root)], rf"{stem}-", silent=True, terse=True)
    candidates = []
    debug = os.environ.get("GEN_EB_DEBUG")
    for hit in filter(lambda h: h.lower().endswith(".eb"), hits):
        try:
            easyconfig = EasyConfig(hit, validate=False)
        except Exception:
            continue
        tc = easyconfig["toolchain"]
        # A dependency is declared below without its own toolchain, so EasyBuild
        # resolves it under one of the recipe toolchain's subtoolchains. Only
        # modules built on a toolchain the hierarchy provides are usable.
        tc_ok = (not tc["name"]) or (tc["name"], tc["version"]) in toolchains
        if debug:
            print(
                f"DEBUG {software}: {easyconfig['name']}/{easyconfig['version']} "
                f"tc=({tc['name']}/{tc['version']}) "
                f"name={canonicalize_name(easyconfig['name']) == canonicalize_name(software)} "
                f"final={is_final(easyconfig['version'])} tc_ok={tc_ok} "
                f"hit={hit}",
                file=sys.stderr,
            )
        if (
            canonicalize_name(easyconfig["name"]) == canonicalize_name(software)
            and is_final(easyconfig["version"])
            and tc_ok
        ):
            candidates.append((easyconfig["name"], easyconfig["version"]))
    return max(candidates, key=lambda c: Version(c[1]), default=None)


def import_name(wheel: Wheel) -> str | None:
    try:
        data = urllib.request.urlopen(wheel.url, timeout=60).read()
        archive = zipfile.ZipFile(io.BytesIO(data))
    except (OSError, zipfile.BadZipFile):
        return None
    names = archive.namelist()
    top_level = next((n for n in names if n.endswith("/top_level.txt")), None)
    if top_level is not None:
        modules = archive.read(top_level).decode().split()
    else:
        modules = sorted(
            {
                n.split("/", 1)[0]
                for n in names
                if "/" in n
                and not n.startswith(("_", "."))
                and not re.match(r"[^/]+-\d[^/]*(\.dist-info|\.data)\b/", n)
            }
        )
    return next(
        (m for m in modules if not m.startswith("_") and not m.endswith("__mypyc")),
        None,
    )


def is_final(version: str) -> bool:
    parsed = Version(version)
    return not (
        parsed.is_prerelease
        or parsed.is_postrelease
        or parsed.is_devrelease
        or parsed.local is not None
    )


def locked_wheel(package: dict, python_tag: str, arch: str) -> Wheel | None:
    return best_wheel(
        wheels=(
            Wheel(*w["url"].rsplit("/", 1), w["hash"].removeprefix("sha256:"))
            for w in package.get("wheels", [])
        ),
        python_tag=python_tag,
        arch=arch,
    )


def specifiers_on(
    name: NormalizedName,
    sources: set[str],
    closure: dict[str, dict],
    env: dict[str, str],
) -> SpecifierSet:
    """The specifiers that ``sources`` (closure package names) impose on ``name``."""
    join_on = ",".join(
        str(req.specifier)
        for source in sources
        if (package := closure.get(source))
        for req in map(
            Requirement,
            pypi(package["name"], package["version"])["info"]["requires_dist"] or [],
        )
        if applies(str(req.marker or ""), env)
        and canonicalize_name(req.name) == name
        and str(req.specifier)
    )
    return SpecifierSet(join_on)


def is_bundle_compatible(
    bundle_exts: dict[NormalizedName, str],
    closure: dict[str, dict],
    env: dict[str, str],
) -> bool:
    for ext_name, ext_version in bundle_exts.items():
        if not ext_version:
            continue
        requires = pypi(ext_name, ext_version)["info"]["requires_dist"] or []
        for req in map(Requirement, requires):
            name = canonicalize_name(req.name)
            if (
                name in closure
                and applies(str(req.marker or ""), env)
                and req.specifier
                and not req.specifier.contains(
                    Version(closure[name]["version"]), prereleases=True
                )
            ):
                return False
    for ext_name, ext_version in bundle_exts.items():
        if not ext_version or ext_name not in closure:
            continue
        if not specifiers_on(ext_name, set(closure), closure, env).contains(
            Version(ext_version), prereleases=True
        ):
            return False
    return True


@cache
def pypi(name: str, version: str = "") -> dict:
    path = f"{name}/{version}" if version else name
    url = f"https://pypi.org/pypi/{path}/json"
    return json.loads(urllib.request.urlopen(url, timeout=60).read())


def render_easyconfig(groups: list[dict[str, EbValue]]) -> str:
    """Render groups of ``key = value`` parameters, separated by blank lines."""
    return (
        "\n\n".join(
            "\n".join(
                f"{key} = {render_value(value) if key != 'software_license' else value}"
                for key, value in group.items()
            )
            for group in groups
        )
        + "\n"
    )


def render_entry(
    name: str,
    version: str,
    python_tag: str,
    wheels: Iterable[Wheel],
    modulename: str | None,
) -> Extension:
    wheels = list(wheels)
    best = {arch: best_wheel(wheels, python_tag, arch) for arch in ARCHES}
    if any(best[arch] is None for arch in ARCHES):
        return name, version
    distinct = {best[arch].filename: best[arch] for arch in ARCHES}
    shared = next(iter(distinct.values()))
    options: dict[str, list[str] | str]
    if len(distinct) == 1:
        options = {"source_urls": [shared.url_dir]}
        if modulename:
            options["modulename"] = modulename
        options["sources"] = [shared.filename]
        options["checksums"] = [shared.sha256]
        return name, version, options

    x86_64_template = best["x86_64"].filename.replace("x86_64", "%(arch)s")
    aarch64_template = best["aarch64"].filename.replace("aarch64", "%(arch)s")
    if x86_64_template != aarch64_template:
        return name, version
    options = {
        "source_urls": list(dict.fromkeys(best[arch].url_dir for arch in ARCHES))
    }
    if modulename:
        options["modulename"] = modulename
    options["sources"] = [x86_64_template]
    options["checksums"] = [{best[arch].filename: best[arch].sha256 for arch in ARCHES}]
    return name, version, options


def render_ext(package: dict, python_tag: str) -> Extension:
    """A bundle extension, installed from its locked wheel when one exists.

    EasyBuild sanity-checks an extension by importing its name-derived module,
    so ``modulename`` is only set where the real import name differs.
    """
    wheels = [
        Wheel(*w["url"].rsplit("/", 1), w["hash"].removeprefix("sha256:"))
        for w in package.get("wheels", [])
    ]
    wheel = next(iter(wheels), None)
    modulename = import_name(wheel) if wheel else None
    return render_entry(
        package["name"],
        package["version"],
        python_tag,
        wheels,
        None if modulename == package["name"].replace("-", "_") else modulename,
    )


def render_value(value: EbValue, indent: int = 0) -> str:
    """Render a plain Python value in EasyBuild's easyconfig style."""
    pad = " " * indent
    inner = " " * (indent + 4)
    match value:
        case str():
            return quote_py_str(value)
        case tuple():
            return f"({', '.join(render_value(v, indent) for v in value)})"
        case [] | [str()]:
            return f"[{', '.join(map(render_value, value))}]"
        case list():
            items = "".join(f"{inner}{render_value(v, indent + 4)},\n" for v in value)
            return f"[\n{items}{pad}]"
        case dict():
            items = "".join(
                f"{inner}{quote_py_str(k)}: {render_value(v, indent + 4)},\n"
                for k, v in value.items()
            )
            return f"{{\n{items}{pad}}}"


def runtime_requirements(name: str, env: dict[str, str]) -> list[str]:
    return sorted(
        {
            canonicalize_name(r.name)
            for r in map(Requirement, pypi(name)["info"]["requires_dist"] or [])
            if applies(str(r.marker or ""), env)
        }
    )


def wheel_rank(filename: str, python_tag: str, arch: str) -> int | None:
    platform_re = rf"any|(many|)linux.*_{re.escape(arch)}"
    ranks: list[int] = []
    for tag in parse_wheel_filename(filename)[3]:
        if not re.fullmatch(platform_re, tag.platform) or tag.abi.endswith("t"):
            continue
        if tag.abi == "none" and tag.interpreter.startswith("py"):
            ranks.append(0 if tag.platform == "any" else 1)
        elif tag.interpreter == python_tag or tag.abi == "abi3":
            ranks.append(2)
    return min(ranks, default=None)


def write_patch(project: dict, relaxed: set[NormalizedName]) -> str | None:
    pinned = {
        *project["dependencies"],
        *project["optional-dependencies"]["report"],
    }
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
    Path(PATCH_NAME).write_text(
        "Relax the ==version pins for dependencies EESSI already provides as\n"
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
    return PATCH_NAME


if __name__ == "__main__":
    # Set up EasyBuild configuration
    set_up_configuration(args=["--terse", "--silence-hook-trigger"])

    # Retrieve EasyBuild dependencies
    root = Path(os.environ["EBROOTEASYBUILD"]) / "easybuild" / "easyconfigs"
    _, python_version, _ = find_easyconfig(root, "Python", "GCCcore")
    pypi_ec, pypi_bundle_version, _ = find_easyconfig(
        root, "Python-bundle-PyPI", "GCCcore"
    )
    scipy_ec, scipy_bundle_version, toolchain_version = find_easyconfig(
        root, "SciPy-bundle", TOOLCHAIN
    )
    toolchains = {
        tuple(mod.split("/", 1))
        for mod in dependencies_for(f"{TOOLCHAIN}/{toolchain_version}", modules_tool())
    }
    pypi_exts = bundle_extensions(pypi_ec)
    scipy_exts = bundle_extensions(scipy_ec)

    # Load project environment
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text())
    project = pyproject["project"]
    subdir = os.environ.get("EESSI_SOFTWARE_SUBDIR")
    arch = subdir.split("/", 1)[0] if subdir else platform.machine()
    version = Version(python_version)
    env = dict(
        implementation_name="cpython",
        os_name="posix",
        platform_machine=arch,
        platform_python_implementation="CPython",
        platform_system="Linux",
        python_full_version=python_version,
        python_version=f"{version.major}.{version.minor}",
        sys_platform="linux",
        extra="report",
    )

    # Classify each uv.lock runtime package by how EESSI satisfies it.
    closure = dependency_closure(tomllib.loads((ROOT / "uv.lock").read_text()), env)
    # SciPy-bundle contents are always provided: numpy/scipy/pandas are heavy
    # native packages with no portable wheel mirror (they link against the
    # toolchain's BLAS), so there is no pip fallback and the bundle is always
    # used. It bundles no auxiliary tool whose pin could conflict, so
    # is_bundle_compatible is not applied to it.
    scipy_names = set(scipy_exts)
    pypi_deps = pypi_exts if is_bundle_compatible(pypi_exts, closure, env) else {}
    pypi_bundle: dict[NormalizedName, tuple[str, str]] = {}
    module_candidates: dict[NormalizedName, tuple[str, str]] = {}
    for package in closure.values():
        name = canonicalize_name(package["name"])
        if name in scipy_names:
            continue
        if name in pypi_deps and pypi_deps[name]:
            pypi_bundle[name] = (package["name"], pypi_deps[name])
        elif module := find_module_version(root, package["name"], toolchains):
            module_candidates[name] = module
    ext_modules: set[str] = set(closure) - scipy_names
    eessi_modules: dict[NormalizedName, tuple[str, str]] = {}
    while modules := [
        *(
            name
            for name, module in pypi_bundle.items()
            if name in ext_modules
            and specifiers_on(name, ext_modules, closure, env).contains(
                Version(module[1])
            )
        ),
        *(
            name
            for name, module in module_candidates.items()
            if name in ext_modules
            and specifiers_on(name, ext_modules, closure, env).contains(
                Version(module[1])
            )
        ),
    ]:
        for name in modules:
            if name in module_candidates:
                eessi_modules[name] = module_candidates[name]
            ext_modules.discard(name)
    provided = set(closure) - ext_modules

    # Build the list of EESSI-provided dependencies
    dependencies = {
        "Python": python_version,
        **{module: version for module, version in eessi_modules.values()},
    }
    if pypi_bundle:
        dependencies["Python-bundle-PyPI"] = pypi_bundle_version
    if closure.keys() & scipy_names:
        dependencies["SciPy-bundle"] = scipy_bundle_version

    # Collect build requirements from Python dependencies
    ext_list: list[dict] = [
        package for name, package in closure.items() if name in ext_modules
    ]
    python_tag = f"cp{version.major}{version.minor}"
    with ThreadPoolExecutor() as pool:
        requirements = [
            *map(Requirement, pyproject["build-system"]["requires"]),
            *(
                r
                for reqs in pool.map(
                    lambda p: build_requirements(p["name"], p["version"]),
                    [
                        p
                        for p in ext_list
                        if any(
                            locked_wheel(p, python_tag, arch) is None for arch in ARCHES
                        )
                    ],
                )
                for r in reqs
            ),
        ]
    backend_specifiers: dict[NormalizedName, list[str]] = {}
    for r in requirements:
        specifiers = backend_specifiers.setdefault(canonicalize_name(r.name), [])
        if r.specifier and str(r.specifier) not in specifiers:
            specifiers.append(str(r.specifier))
    backends, supplied_backends = bootstrap_backends(
        backend_specifiers,
        set(pypi_deps),
        {canonicalize_name(p["name"]): p["version"] for p in ext_list},
        python_tag,
        env,
        root,
        toolchains,
    )
    dependencies.update(
        {
            module_name: module_version
            for module_name, module_version in supplied_backends.values()
        }
    )

    # Build ext_list section
    exts_list: list[Extension] = [
        *backends.values(),
        *(
            render_ext(p, python_tag)
            for p in ext_list
            if canonicalize_name(p["name"]) not in backends
        ),
    ]
    streamflow_options: dict[str, list[str] | str] = {"sources": ["streamflow.tar.gz"]}
    if relax_patch := write_patch(project, provided):
        streamflow_options["patches"] = [relax_patch]
    exts_list.append(("streamflow", project["version"], streamflow_options))

    # Write the EasyBuild file
    sys.stdout.write(
        render_easyconfig(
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
