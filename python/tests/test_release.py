import importlib.util
import io
import json
from pathlib import Path
import subprocess
import tempfile
import shutil
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
import zipfile

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "python_release.py"
spec = importlib.util.spec_from_file_location("python_release", SCRIPT)
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)


class ReleaseTests(unittest.TestCase):
    def test_version_policy_and_shell_input_rejection(self):
        for tag in ("python-v1.0.0", "python-v2.3.0rc1", "python-v1.0.0.post1"):
            self.assertEqual(release.tag_version(tag), tag[len("python-v"):])
        for tag in ("v1.0.0", "python-v01.0.0", "python-v1.0.0.dev1", "python-v1.0.0+local",
                    "python-v1.0.0;echo secret", "python-v$(id)", "python-v1.0.0\ncommit=x"):
            with self.assertRaises(ValueError):
                release.tag_version(tag)

    def test_unmerged_or_missing_tag_is_rejected(self):
        with patch.object(subprocess, "check_output", return_value="a" * 40 + "\n"), \
             patch.object(subprocess, "run", side_effect=subprocess.CalledProcessError(1, "git")):
            with self.assertRaises(subprocess.CalledProcessError):
                release.resolve_tag("python-v1.0.0")

    def test_desktop_version_uses_the_release_tag(self):
        for tag, version in (
            ("1.23.1-20261119", "1.23.1.post20261119"),
            ("1.23.1-20261120", "1.23.1.post20261120"),
            ("v1.23.1", "1.23.1"),
        ):
            self.assertEqual(release.desktop_tag_version(tag), version)
        for tag in ("python-v1.23.1", "v01.23.1", "v1.23.1-rc1", "1.23.1-2026119", "v1.23.1\ncommit=x"):
            with self.subTest(tag=tag), self.assertRaises(ValueError):
                release.desktop_tag_version(tag)


    def test_stable_desktop_release_dispatches_production_on_main(self):
        tag = "1.24.0-20261215"
        commit = "a" * 40
        stable = json.dumps({"tag_name": tag, "draft": False, "prerelease": False,
                             "published_at": "2026-12-15T20:58:12Z"})
        run_url = "https://github.com/TCIA/data-retriever/actions/runs/123"
        with patch.object(release, "already_on_pypi", return_value=False), \
             patch.object(subprocess, "check_output", side_effect=[stable, "", run_url]) as gh:
            result = release.dispatch_desktop("TCIA/data-retriever", tag, "99", commit)
        self.assertIn(run_url, result)
        self.assertEqual(gh.call_args_list[0].args[0], ["gh", "api", "repos/TCIA/data-retriever/releases/99"])
        self.assertEqual(gh.call_args.args[0], [
            "gh", "workflow", "run", "python-release.yml", "--repo", "TCIA/data-retriever",
            "--ref", "main", "-f", f"tag={tag}", "-f", f"release_commit={commit}", "-f", "target=pypi",
        ])

    def test_promoted_release_dispatches_once_across_release_events(self):
        tag = "1.24.0-20261215"
        commit = "a" * 40
        metadata = {"tag_name": tag, "draft": False, "prerelease": True,
                    "published_at": "2026-12-15T20:58:12Z"}
        prerelease = json.dumps(metadata)
        stable = json.dumps({**metadata, "prerelease": False})
        production_run = f"Publish Python {tag} to pypi\thttps://example.com/run/123"
        test_run = f"Publish Python {tag} to testpypi\thttps://example.com/run/122"
        responses = [prerelease, stable, test_run, "https://example.com/run/123",
                     stable, f"{test_run}\n{production_run}"]
        with patch.object(release, "already_on_pypi", return_value=False), \
             patch.object(subprocess, "check_output", side_effect=responses) as gh:
            self.assertIn("not published as stable", release.dispatch_desktop("TCIA/data-retriever", tag, "99", commit))
            self.assertIn("Dispatched", release.dispatch_desktop("TCIA/data-retriever", tag, "99", commit))
            self.assertIn("already dispatched", release.dispatch_desktop("TCIA/data-retriever", tag, "99", commit))
        self.assertEqual(sum(call.args[0][:3] == ["gh", "workflow", "run"] for call in gh.call_args_list), 1)

    def test_dispatch_skips_python_tags_and_already_published_versions(self):
        commit = "a" * 40
        tag = "1.24.0-20261215"
        stable = json.dumps({"tag_name": tag, "draft": False, "prerelease": False,
                             "published_at": "2026-12-15T20:58:12Z"})
        with patch.object(release, "already_on_pypi", return_value=True) as pypi, \
             patch.object(subprocess, "check_output", return_value=stable) as gh:
            self.assertIn("only desktop release tags", release.dispatch_desktop("TCIA/data-retriever", "python-v1.0.0", "98", commit))
            gh.assert_not_called()
            self.assertIn("already on PyPI", release.dispatch_desktop("TCIA/data-retriever", tag, "99", commit))
            gh.assert_called_once()
            pypi.assert_called_once_with("1.24.0.post20261215")

    def test_dispatch_fails_on_lookup_error_or_retagged_release(self):
        tag = "1.24.0-20261215"
        with patch.object(subprocess, "check_output", side_effect=subprocess.CalledProcessError(1, "gh")):
            with self.assertRaises(subprocess.CalledProcessError):
                release.dispatch_desktop("TCIA/data-retriever", tag, "99", "a" * 40)
        with patch.object(subprocess, "check_output", return_value='{"tag_name": "1.25.0"}'):
            with self.assertRaisesRegex(ValueError, "no longer points"):
                release.dispatch_desktop("TCIA/data-retriever", tag, "99", "a" * 40)

    def test_pypi_preflight_requires_the_complete_platform_matrix(self):
        version = "1.24.0.post20261215"
        files = [{"filename": f"tcia_data_retriever-{version}-py3-none-{platform}.whl", "yanked": False}
                 for platform in release.PLATFORMS]
        for urls in (files[:-1], [{**files[0], "yanked": True}, *files[1:]]):
            with patch.object(release, "urlopen", return_value=io.StringIO(json.dumps({"urls": urls}))):
                with self.assertRaisesRegex(ValueError, "incomplete release"):
                    release.already_on_pypi(version)
        with patch.object(release, "urlopen", return_value=io.StringIO(json.dumps({"urls": files}))):
            self.assertTrue(release.already_on_pypi(version))
        with patch.object(release, "urlopen", side_effect=HTTPError("https://pypi.org", 404, "Not Found", {}, None)):
            self.assertFalse(release.already_on_pypi(version))
        with patch.object(release, "urlopen", side_effect=HTTPError("https://pypi.org", 503, "Unavailable", {}, None)):
            with self.assertRaises(HTTPError):
                release.already_on_pypi(version)

    def wheels(self, directory, *, commit="a" * 40):
        for platform in release.PLATFORMS:
            path = Path(directory) / f"tcia_data_retriever-1.0.0-py3-none-{platform}.whl"
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("tcia_data_retriever/_build.json", json.dumps({"version": "1.0.0", "git_commit": commit}))
                archive.writestr("tcia_data_retriever-1.0.0.dist-info/METADATA", "Name: tcia-data-retriever\nVersion: 1.0.0\n")

    def test_complete_matrix_is_accepted(self):
        with tempfile.TemporaryDirectory() as directory:
            self.wheels(directory)
            release.check_wheels(directory, "1.0.0", "a" * 40)

    def test_missing_platform_wrong_version_and_wrong_commit_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            self.wheels(directory)
            for version, commit in (("2.0.0", "a" * 40), ("1.0.0", "b" * 40)):
                with self.assertRaises(ValueError):
                    release.check_wheels(directory, version, commit)
            next(Path(directory).glob("*.whl")).unlink()
            with self.assertRaises(ValueError):
                release.check_wheels(directory, "1.0.0", "a" * 40)

    def test_wrong_project_and_duplicate_platform_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            self.wheels(directory)
            original = Path(directory) / "tcia_data_retriever-1.0.0-py3-none-win_amd64.whl"
            wrong = original.with_name(original.name.replace("tcia_data_retriever", "other_project"))
            original.rename(wrong)
            with self.assertRaises(ValueError):
                release.check_wheels(directory, "1.0.0", "a" * 40)
            wrong.rename(original)
            next(Path(directory).glob("*manylinux*.whl")).unlink()
            duplicate = original.with_name(original.name.replace("-py3-", "-1-py3-"))
            shutil.copyfile(original, duplicate)
            with self.assertRaisesRegex(ValueError, "duplicate"):
                release.check_wheels(directory, "1.0.0", "a" * 40)

    def test_resolve_real_git_tag_requires_main_ancestry(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            def git(*args):
                return subprocess.check_output(["git", "-C", directory, *args], text=True, stderr=subprocess.DEVNULL).strip()
            git("init", "--initial-branch=main")
            (root / "scripts").mkdir()
            (root / "scripts" / "python_release.py").write_text("# release contract\n")
            git("add", ".")
            git("-c", "user.name=ReleaseTest", "-c", "user.email=release@example.invalid", "-c", "commit.gpgsign=false", "commit", "-m", "fixture")
            commit = git("rev-parse", "HEAD")
            git("update-ref", "refs/remotes/origin/main", commit)
            git("tag", "python-v1.0.0")
            self.assertEqual(release.resolve_tag("python-v1.0.0", root), ("1.0.0", commit))
            desktop_tag = "1.23.1-20261119"
            git("-c", "user.name=ReleaseTest", "-c", "user.email=release@example.invalid",
                "-c", "tag.gpgsign=false", "tag", "-am", "Desktop release", desktop_tag)
            self.assertEqual(
                release.resolve_tag(desktop_tag, root, expected_desktop_commit=commit),
                ("1.23.1.post20261119", commit),
            )
            with self.assertRaisesRegex(ValueError, "published release commit"):
                release.resolve_tag(desktop_tag, root, expected_desktop_commit="b" * 40)
            with self.assertRaises(ValueError):
                release.resolve_tag(desktop_tag, root)
            (root / "change.txt").write_text("not merged\n")
            git("add", ".")
            git("-c", "user.name=ReleaseTest", "-c", "user.email=release@example.invalid", "-c", "commit.gpgsign=false", "commit", "-m", "unmerged")
            git("tag", "python-v2.0.0")
            with self.assertRaises(subprocess.CalledProcessError):
                release.resolve_tag("python-v2.0.0", root)


if __name__ == "__main__":
    unittest.main()
