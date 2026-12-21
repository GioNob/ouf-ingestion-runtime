"""Offline gh simulation for the D-130 publisher and return drill."""
import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts/ci"))
import predecessor_asset as subject

SHA = "a" * 40
TAG = "predecessor/ingestion-aaaaaaa"
NAME = "ingestion-governed-image-42"
IMAGE = hashlib.sha256(b"{}").hexdigest()


def fixture(revision=SHA):
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w:gz") as tar:
        config = "blobs/sha256/" + IMAGE
        for name, data in [(config, b"{}"), ("manifest.json", json.dumps([{"Config": config}]).encode())]:
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    data = archive.getvalue()
    digest = hashlib.sha256(data).hexdigest()
    manifest = dict(schema="ouf.ingestion-tested-image.v1", repository=subject.REPO,
                    reviewedSourceCommit=SHA, testedCommit=revision, imageRevisionLabel=SHA,
                    imageTag="ouf-ingestion:" + SHA, workflowRunId="42", imageId="sha256:" + IMAGE,
                    archiveName="image.tar.gz", archiveSha256=digest, archiveBytes=len(data))
    result = io.BytesIO()
    with zipfile.ZipFile(result, "w") as bundle:
        bundle.writestr("image.tar.gz", data)
        bundle.writestr("manifest.json", json.dumps(manifest))
        bundle.writestr("SHA256SUMS", f"{digest}  image.tar.gz\n")
    return result.getvalue()


class Predecessor(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.zip = fixture()
        self.release = None
        self.corrupt = False
        self.bad_digest = False
        self.calls = []
        self.enterContext(patch.object(subprocess, "run", self.fake))

    def fake(self, cmd, **kwargs):
        self.calls.append(cmd[2])
        if cmd[:2] == ["docker", "load"]:
            return
        self.assertEqual(cmd[0], "gh")
        if cmd[1] == "api":
            path = cmd[2].removeprefix(f"repos/{subject.REPO}/")
            if path == f"actions/runs/42/artifacts?name={NAME}":
                digest = hashlib.sha256(self.zip).hexdigest()
                artifact = dict(name=NAME, expired=False, id=17, workflow_run=dict(id=42, head_sha=SHA),
                                digest="sha256:" + ("0"*64 if self.bad_digest else digest))
                data = dict(total_count=1, artifacts=[artifact])
            elif path == "actions/artifacts/17/zip":
                kwargs["stdout"].write(self.zip)
                data = None
            elif path.startswith("actions/workflows/module-ci.yml/runs?"):
                data = dict(total_count=1, workflow_runs=[dict(id=42)])
            elif path in ("releases/tags/" + TAG, "git/ref/tags/" + TAG):
                if not self.release:
                    return subprocess.CompletedProcess(cmd, 1, stderr=b"gh: Not Found (HTTP 404)")
                data = self.release if path.startswith("releases") else {"object": {"sha": SHA}}
            else:
                self.fail(path)
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(data).encode())
        self.assertEqual(cmd[1], "release")
        self.assertEqual(cmd[3], TAG)
        if cmd[2] == "create":
            self.assertIn("--prerelease", cmd)
            self.assertIn("--latest=false", cmd)
            self.assertEqual(cmd[cmd.index("--target")+1], SHA)
            notes = Path(cmd[cmd.index("--notes-file")+1]).read_text(encoding="utf-8")
            self.assertIn("sha256:" + IMAGE, notes)
            self.release = dict(body=notes, prerelease=True, draft=False, assets=[])
        elif cmd[2] == "upload":
            self.assertNotIn("--clobber", cmd)
            self.uploaded = Path(cmd[4]).read_bytes()
            self.release["assets"].append(dict(name=Path(cmd[4]).name))
        elif cmd[2] == "download":
            path = Path(cmd[cmd.index("-D")+1]) / cmd[cmd.index("-p")+1]
            path.write_bytes(b"changed" if self.corrupt else self.uploaded)
        else:
            self.fail(cmd)

    def publish(self):
        with tempfile.TemporaryDirectory() as work:
            subject.publish(Path(work), TAG, SHA, "42")

    def test_idempotent_and_asset_first(self):
        self.publish()
        self.publish()
        self.assertEqual(self.uploaded, self.zip)
        for action in ("create", "upload"):
            self.assertEqual(self.calls.count(action), 1)
        self.assertEqual(self.calls.count("download"), 2)
        self.calls.clear()
        subject.recover(self.directory, TAG, SHA)
        self.assertFalse(any("/actions/" in call for call in self.calls))
        self.assertEqual((self.directory / "old.id").read_text().strip(), "sha256:" + IMAGE)

    def test_collision(self):
        self.publish()
        self.zip += b"different ZIP"
        with self.assertRaisesRegex(SystemExit, "collision"):
            self.publish()
        self.assertEqual(self.calls.count("upload"), 1)

    def test_bad_actions_digest(self):
        self.bad_digest = True
        with self.assertRaisesRegex(SystemExit, "Actions SHA"):
            self.publish()
        self.assertNotIn("create", self.calls)

    def test_wrong_commit(self):
        self.zip = fixture("b"*40)
        with self.assertRaisesRegex(SystemExit, "Manifest"):
            self.publish()
        self.assertNotIn("create", self.calls)

    def test_corrupt_readback_and_no_fallback(self):
        self.corrupt = True
        with self.assertRaisesRegex(SystemExit, "Release SHA"):
            self.publish()
        self.calls.clear()
        with self.assertRaisesRegex(SystemExit, "Release SHA"):
            subject.recover(self.directory, TAG, SHA)
        self.assertFalse(any("/actions/" in call for call in self.calls))

    def test_missing_release(self):
        subject.recover(self.directory, TAG, SHA)
        self.assertTrue((self.directory / "old.id").exists())

    def test_only_historical_bridge_can_rebuild(self):
        for revision in (subject.BRIDGE, SHA):
            with patch.object(subject, "api", side_effect=[
                    None, None, dict(total_count=1, workflow_runs=[dict(id=42)]),
                    dict(total_count=0, artifacts=[])]):
                if revision == subject.BRIDGE:
                    subject.recover(self.directory, TAG, revision)
                    self.assertFalse((self.directory / "old.id").exists())
                else:
                    with self.assertRaises(SystemExit):
                        subject.recover(self.directory, TAG, revision)

    def test_api_error_does_not_fall_back(self):
        error = subprocess.CompletedProcess([], 1, stderr=b"gh: Forbidden (HTTP 403)")
        with patch.object(subprocess, "run", return_value=error) as gh:
            with self.assertRaisesRegex(SystemExit, "GitHub API failed"):
                subject.recover(self.directory, TAG, SHA)
            gh.assert_called_once()

    def test_workflow_scope(self):
        workflows = ROOT / ".github/workflows"
        producer = (workflows / "module-ci.yml").read_text()
        publisher = (workflows / "publish-predecessor.yml").read_text()
        name = producer.splitlines()[0].removeprefix("name: ")
        self.assertIn(f"workflows: ['{name}']", publisher)
        self.assertIn("branches: [main]", publisher)
        self.assertIn("workflow_run.conclusion == 'success'", publisher)
        self.assertIn("workflow_run.event == 'push'", publisher)
        self.assertIn("permissions: {}", publisher)
        self.assertIn("permissions: {actions: read, contents: write}", publisher)
        self.assertIn("runs-on: ubuntu-24.04", publisher)
        self.assertRegex(publisher, r"actions/checkout@[a-f0-9]{40}")
        main_push = "github.event_name == 'push' && github.ref == 'refs/heads/main'"
        self.assertEqual(producer.count(f"if: github.event_name == 'pull_request' || ({main_push})"), 2)
        self.assertIn("GH_TOKEN: ${{ (github.event_name == 'workflow_dispatch' || ("
                      + main_push + ")) && github.token || '' }}", producer)


if __name__ == "__main__":
    unittest.main()
