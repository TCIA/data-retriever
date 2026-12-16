"""Validate Python release identity and dispatch eligible desktop releases."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import zipfile
from email.parser import BytesParser
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import urlopen

from packaging.utils import parse_wheel_filename
from packaging.version import Version

PLATFORMS = {
    "manylinux_2_17_x86_64", "win_amd64", "macosx_11_0_x86_64", "macosx_11_0_arm64",
}

DESKTOP_TAG = re.compile(
    r"v?(?P<version>(?:0|[1-9][0-9]*)(?:\.(?:0|[1-9][0-9]*)){2})(?:-(?P<date>[1-9][0-9]{7}))?"
)


def tag_version(tag):
    if not re.fullmatch(r"python-v[0-9][0-9A-Za-z.]*", tag):
        raise ValueError("Use a python-v tag such as python-v1.0.0 or python-v1.0.0rc1")
    raw = tag.removeprefix("python-v")
    version = Version(raw)
    if str(version) != raw or version.is_devrelease or version.local:
        raise ValueError("Use a canonical PEP 440 version without dev/local suffixes")
    return str(version)


def desktop_tag_version(tag):
    match = DESKTOP_TAG.fullmatch(tag)
    if not match:
        raise ValueError("Expected a desktop tag like 1.23.1-20261119 or v1.23.1")
    version = match["version"]
    if match["date"]:
        version += f".post{match['date']}"
    return version


def already_on_pypi(version):
    url = f"https://pypi.org/pypi/tcia-data-retriever/{quote(version, safe='')}/json"
    try:
        with urlopen(url, timeout=15) as response:
            published = {file["filename"] for file in json.load(response)["urls"] if not file["yanked"]}
    except HTTPError as error:
        if error.code == 404:
            return False
        raise

    expected = {f"tcia_data_retriever-{version}-py3-none-{platform}.whl" for platform in PLATFORMS}
    if not expected <= published:
        raise ValueError(f"PyPI has an incomplete release for {version}. Missing wheels: {', '.join(sorted(expected - published))}")
    return True


def dispatch_desktop(repository, tag, release_id, commit):
    try:
        version = desktop_tag_version(tag)
    except ValueError:
        return f"Skipped {tag}: only desktop release tags are published automatically."

    if not re.fullmatch(r"[0-9]+", release_id) or not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("Expected a GitHub release ID and the event's commit SHA")

    release = json.loads(subprocess.check_output(
        ["gh", "api", f"repos/{repository}/releases/{release_id}"], text=True,
    ))
    if release["tag_name"] != tag:
        raise ValueError(f"The release no longer points to the event's tag {tag}")
    if release["draft"] or release["prerelease"] or not release["published_at"]:
        return f"Skipped {tag}: the release is not published as stable."
    if already_on_pypi(version):
        return f"Skipped {tag}: all wheels for {version} are already on PyPI."

    # A stable release may emit more than one event. The dispatcher runs are
    # serialized per tag, and explicitly requested manual retries stay available.
    existing_runs = subprocess.check_output(
        ["gh", "api", "--paginate",
         f"repos/{repository}/actions/workflows/python-release.yml/runs"
         "?branch=main&event=workflow_dispatch&per_page=100",
         "--jq", ".workflow_runs[] | [.display_title, .html_url] | @tsv"],
        text=True,
    )
    title = f"Publish Python {tag} to pypi"
    for run in existing_runs.splitlines():
        run_title, run_url = run.split("\t", 1)
        if run_title == title:
            return f"Skipped {tag}: a production run was already dispatched. {run_url}"

    run_url = subprocess.check_output(
        ["gh", "workflow", "run", "python-release.yml", "--repo", repository, "--ref", "main",
         "-f", f"tag={tag}", "-f", f"release_commit={commit}", "-f", "target=pypi"],
        text=True,
    ).strip()
    return f"Dispatched {tag} ({commit}) to publish {version} from main. {run_url}".strip()


def resolve_tag(tag, repo=None, *, expected_desktop_commit=""):
    version = desktop_tag_version(tag) if expected_desktop_commit else tag_version(tag)
    commit = subprocess.check_output(
        ["git", "rev-parse", "--verify", f"refs/tags/{tag}^{{commit}}"], text=True, cwd=repo
    ).strip()
    if expected_desktop_commit and expected_desktop_commit != commit:
        raise ValueError("The desktop release tag does not match the published release commit")
    subprocess.run(["git", "merge-base", "--is-ancestor", commit, "origin/main"], check=True, cwd=repo)
    # An old packaging-only commit cannot be released using this new contract.
    subprocess.run(["git", "cat-file", "-e", f"{commit}:scripts/python_release.py"], check=True, cwd=repo)
    return version, commit


def check_wheels(directory, version, commit):
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError("Expected an immutable source commit SHA")
    wheels = list(Path(directory).glob("*.whl"))
    if len(wheels) != len(PLATFORMS):
        raise ValueError("Expected exactly four platform wheels")
    found = set()
    for wheel in wheels:
        name, parsed_version, _, tags = parse_wheel_filename(wheel.name)
        if name != "tcia-data-retriever" or str(parsed_version) != version:
            raise ValueError("Unexpected project name or release version")
        if len(tags) != 1:
            raise ValueError("Expected one explicit platform tag per wheel")
        tag = next(iter(tags))
        if tag.interpreter != "py3" or tag.abi != "none" or tag.platform not in PLATFORMS or tag.platform in found:
            raise ValueError("Unexpected or duplicate platform wheel")
        found.add(tag.platform)
        with zipfile.ZipFile(wheel) as archive:
            build = json.loads(archive.read("tcia_data_retriever/_build.json"))
            metadata_paths = [n for n in archive.namelist() if n.endswith(".dist-info/METADATA")]
            if len(metadata_paths) != 1:
                raise ValueError("Expected exactly one distribution metadata record")
            metadata = BytesParser().parsebytes(archive.read(metadata_paths[0]))
            if metadata["Name"] != "tcia-data-retriever" or metadata["Version"] != version:
                raise ValueError("Distribution metadata does not match release identity")
            if build["version"] != version or build["git_commit"] != commit:
                raise ValueError("Bundled executable provenance does not match release identity")
    if found != PLATFORMS:
        raise ValueError("Incomplete platform matrix")


if __name__ == "__main__":
    if sys.argv[1] == "resolve-tag":
        version, commit = resolve_tag(
            os.environ["RELEASE_TAG"], expected_desktop_commit=os.environ.get("EXPECTED_RELEASE_COMMIT", "")
        )
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
            output.write(f"version={version}\ncommit={commit}\n")
        print(f"Release {version} from {commit}")
    elif sys.argv[1] == "dispatch-desktop":
        print(f"Handling release event: {os.environ['RELEASE_ACTION']}", flush=True)
        decision = dispatch_desktop(
            os.environ["GITHUB_REPOSITORY"], os.environ["RELEASE_TAG"],
            os.environ["RELEASE_ID"], os.environ["RELEASE_COMMIT"],
        )
        print(decision)
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
            summary.write(decision + "\n")
    elif sys.argv[1] == "check-pypi":
        version = os.environ["RELEASE_VERSION"]
        published = already_on_pypi(version)
        if published:
            print(f"All wheels for {version} are already on PyPI. Skipping the build and upload.")
        with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
            output.write(f"already_published={str(published).lower()}\n")
    elif sys.argv[1] == "check-wheels":
        check_wheels(sys.argv[2], os.environ["RELEASE_VERSION"], os.environ["RELEASE_COMMIT"])
    else:
        raise ValueError("Unknown release validation command")
