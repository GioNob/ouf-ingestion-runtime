"""D-130: preserve and recover the original governed Ingestion ZIP."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tempfile
import zipfile

REPO = "GioNob/ouf-ingestion-runtime"
BRIDGE = "0fa4354dbc77d8198c79311bfe195eb0ab2fe06a"


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def api(path, *, optional=False, output=None):
    result = subprocess.run(["gh", "api", f"repos/{REPO}/{path}"],
                            stdout=output or subprocess.PIPE, stderr=subprocess.PIPE)
    if result.returncode:
        if optional and b"(HTTP 404)" in result.stderr:
            return None
        raise SystemExit(f"GitHub API failed: {path}")
    if output is None:
        return json.loads(result.stdout)


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_image(path, sha, run):
    # Inspect as data only. Never load or execute an image in the write job.
    with zipfile.ZipFile(path) as bundle:
        require(sorted(bundle.namelist()) == ["SHA256SUMS", "image.tar.gz", "manifest.json"],
                "Unexpected governed ZIP contents")
        manifest = json.loads(bundle.read("manifest.json"))
        expected = dict(schema="ouf.ingestion-tested-image.v1", repository=REPO,
                        reviewedSourceCommit=sha, testedCommit=sha, imageRevisionLabel=sha,
                        imageTag=f"ouf-ingestion:{sha}", workflowRunId=str(run),
                        archiveName="image.tar.gz")
        require(all(manifest.get(k) == v for k, v in expected.items()), "Manifest mismatch")
        image = manifest["imageId"]
        require(re.fullmatch(r"sha256:[0-9a-f]{64}", image), "Invalid image ID")
        archive = path.parent / "image.tar.gz"
        with bundle.open(archive.name) as src, archive.open("wb") as dst:
            shutil.copyfileobj(src, dst)
        digest = checksum(archive)
        require(archive.stat().st_size == manifest["archiveBytes"]
                and digest == manifest["archiveSha256"]
                and bundle.read("SHA256SUMS") == f"{digest}  image.tar.gz\n".encode(),
                "Archive checksum mismatch")

    identifier = image.split(":")[1]
    with tarfile.open(archive, "r:gz") as saved:
        entry, = json.load(saved.extractfile("manifest.json"))
        blob = f"blobs/sha256/{identifier}"
        if entry["Config"] in (f"{identifier}.json", blob):
            member = entry["Config"]
        else:
            # With a containerd image store the ID can identify the OCI descriptor.
            index = json.load(saved.extractfile("index.json"))
            require(any(item["digest"] == image for item in index["manifests"]),
                    "Unexpected OCI descriptor")
            member = blob
        require(hashlib.file_digest(saved.extractfile(member), "sha256").hexdigest() == identifier,
                "Docker image ID mismatch")
    return image


def release_info(tag, sha):
    release = api(f"releases/tags/{tag}", optional=True)
    ref = api(f"git/ref/tags/{tag}", optional=True)
    if ref or release:
        require(ref and ref["object"]["sha"] == sha, "Predecessor tag collision")
    if release:
        require(release["prerelease"] and not release["draft"], "Unexpected release type")
    return release


def download_asset(release, tag, directory):
    assets = [a for a in release["assets"] if a["name"].startswith("ingestion-governed-image-")]
    if not assets:
        return None
    asset, = assets
    match = re.fullmatch(r"ingestion-governed-image-([0-9]+)\.zip", asset["name"])
    require(match, "Unexpected predecessor asset")
    path = directory / asset["name"]
    subprocess.run(["gh", "release", "download", tag, "-R", REPO, "-p", path.name,
                    "-D", str(directory)], check=True)
    digest = checksum(path)
    notes = release["body"].splitlines()
    require(f"- SHA-256 zip: {digest}" in notes and f"- digest Actions: sha256:{digest}" in notes
            and asset.get("digest") in (None, "sha256:" + digest), "Release SHA-256 mismatch")
    return path, match[1], digest


def actions_zip(directory, sha, run):
    name = f"ingestion-governed-image-{run}"
    listing = api(f"actions/runs/{run}/artifacts?name={name}")
    if listing["total_count"] == 0 and sha == BRIDGE:
        return None
    require(listing["total_count"] == 1, "Expected one governed image")
    artifact, = listing["artifacts"]
    require(artifact["name"] == name and artifact["expired"] is False
            and artifact["workflow_run"]["id"] == int(run)
            and artifact["workflow_run"]["head_sha"] == sha, "Invalid or expired artifact")
    path = directory / (name + ".zip")
    with path.open("wb") as output:
        api(f"actions/artifacts/{artifact['id']}/zip", output=output)
    digest = checksum(path)
    require(artifact["digest"] == "sha256:" + digest, "Actions SHA-256 mismatch")
    return path, digest, artifact["id"]


def publish(directory, tag, sha, run):
    source = actions_zip(directory, sha, run)
    require(source, "Missing governed image")
    path, digest, artifact = source
    image = verify_image(path, sha, run)
    notes = directory / "notes.md"
    notes.write_text(f"""Immagine predecessore conservata (D-130).

- commit: {sha}
- run: {run}
- artefatto: {artifact} ({path.stem})
- SHA-256 zip: {digest}
- digest Actions: sha256:{digest}
- image ID: {image}
""", encoding="utf-8")
    readback = directory / "readback"
    readback.mkdir()
    release = release_info(tag, sha)
    if release:
        existing = download_asset(release, tag, readback)
        if existing:
            require(existing[2] == digest, "Predecessor ZIP collision")
            print("GIA_PRESENTE", tag, digest)
            return
        require(f"- SHA-256 zip: {digest}" in release["body"].splitlines(),
                "Incomplete release with conflicting digest")
    else:
        subprocess.run(["gh", "release", "create", tag, "-R", REPO, "--target", sha,
                        "--prerelease", "--latest=false", "--title", tag,
                        "--notes-file", str(notes)], check=True)
    subprocess.run(["gh", "release", "upload", tag, str(path), "-R", REPO], check=True)
    result = download_asset(release_info(tag, sha), tag, readback)
    require(result and result[2] == digest and result[0].name == path.name, "Readback mismatch")
    # Identical ZIP bytes bind the readback to the verified manifest and image ID.
    print("CONSERVATO", tag, path.name, digest)


def recover(directory, tag, sha):
    release = release_info(tag, sha)
    asset = release and download_asset(release, tag, directory)
    if asset:
        path, run, _ = asset
    else:
        runs = api("actions/workflows/module-ci.yml/runs?branch=main&event=push"
                   f"&status=success&head_sha={sha}")
        require(runs["total_count"] <= 1, "Ambiguous main push")
        source = None
        if runs["total_count"]:
            run = runs["workflow_runs"][0]["id"]
            source = actions_zip(directory, sha, run)
        if not source and sha == BRIDGE and not release:
            print("Legacy V25 bridge without a governed main image; source compatibility only")
            return
        require(source, "Missing governed image")
        path, digest, _ = source
        if release:
            require(f"- SHA-256 zip: {digest}" in release["body"].splitlines(),
                    "Actions fallback differs from prerelease")
    image = verify_image(path, sha, run)
    subprocess.run(["docker", "load", "-i", str(directory / "image.tar.gz")], check=True)
    (directory / "old.id").write_text(image + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["publish", "recover"])
    parser.add_argument("sha")
    parser.add_argument("run_or_directory")
    args = parser.parse_args()
    require(re.fullmatch("[0-9a-f]{40}", args.sha), "Invalid commit")
    tag = "predecessor/ingestion-" + args.sha[:7]
    if args.mode == "publish":
        require(os.environ["GITHUB_REPOSITORY"] == REPO and args.run_or_directory.isdecimal(),
                "Invalid publication scope")
        with tempfile.TemporaryDirectory() as work:
            publish(Path(work), tag, args.sha, args.run_or_directory)
    else:
        recover(Path(args.run_or_directory), tag, args.sha)
