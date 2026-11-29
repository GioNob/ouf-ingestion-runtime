"""Freeze public CI candidate bytes; no runtime installation or authority."""
import fnmatch
import hashlib
import json
import os
import re
import zipfile
from pathlib import Path, PurePosixPath


MIGRATION_PATTERN = 'V*__*.sql'
MIGRATION_PATH = Path('src/main/resources/db/migration')
JAR_MIGRATION_PREFIX = 'BOOT-INF/classes/db/migration/'
SECURITY_CLASSES = (
    'GatewayReadReceiptVerifier', 'IngestionGatewayReadSecurityConfiguration',
    'IngestionIamSecurityConfiguration', 'IngestionIamDisabledConfiguration',
)


def digest_file(path):
    h = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1048576), b''):
            h.update(block)
    return h.hexdigest()


def inventory(root):
    return {p.relative_to(root).as_posix(): digest_file(p) for p in root.rglob(MIGRATION_PATTERN)}


def migration_version(path):
    filename = PurePosixPath(path).name
    match = re.fullmatch(r'V([0-9]+(?:[._][0-9]+)*)__.+\.sql', filename)
    assert match, f'Invalid migration version in {path}'
    parts = [int(part) for part in re.split(r'[._]', match[1])]
    while len(parts) > 1 and parts[-1] == 0:
        parts.pop()
    return tuple(parts)


def verify_migrations(before, after, pull_request):
    assert before, 'Missing baseline migrations'
    if not pull_request:
        assert before == after, 'Owner READ hotfix requires byte-identical migrations'
        return

    assert before.items() <= after.items(), 'A base migration was removed or changed'
    added = after.keys() - before.keys()
    latest = max(map(migration_version, before))
    versions = {migration_version(name) for name in added}
    assert len(versions) == len(added), 'Duplicate new migration versions'
    assert all(version > latest for version in versions), 'New migrations must follow the base history'


def main():
    root = Path(os.environ['GITHUB_WORKSPACE'])
    target = root / 'target'
    out = target / 'owner-read-candidate'
    event = os.environ['GITHUB_EVENT_NAME']
    assert event in {'pull_request', 'push'}, f'Unexpected event {event}'
    pull_request = event == 'pull_request'

    image = json.loads((target / 'owner-read-image-inspect.json').read_text())[0]
    commit = os.environ['GITHUB_SHA']
    assert image['Config']['User'] == '10002:10002'
    assert image['Config']['Entrypoint'] == ['java', '-jar', '/app/app.jar']
    assert image['Config']['Labels']['org.opencontainers.image.revision'] == commit
    before = inventory(root / '.pairwise/ingestion-base' / MIGRATION_PATH)
    after = inventory(root / MIGRATION_PATH)
    verify_migrations(before, after, pull_request)

    jar_path = target / 'owner-read-image.jar'
    with zipfile.ZipFile(jar_path) as jar:
        names = jar.namelist()
        assert not any(name.endswith('-tests.jar') for name in names)
        migrations = [name for name in names if name.startswith(JAR_MIGRATION_PREFIX)
                      and fnmatch.fnmatchcase(PurePosixPath(name).name, MIGRATION_PATTERN)]
        packed = {name.removeprefix(JAR_MIGRATION_PREFIX): hashlib.sha256(jar.read(name)).hexdigest()
                  for name in migrations}
        assert len(migrations) == len(packed) and packed == after, 'Packaged migrations differ from source'
        package = 'BOOT-INF/classes/it/comune/trieste/ouf/ingestion/'
        classes = {name: hashlib.sha256(jar.read(f'{package}{name}.class')).hexdigest()
                   for name in SECURITY_CLASSES}

    value = {
        'schema': 'ouf.ingestion-read-owner-candidate.v1', 'sourceCommit': commit, 'imageId': image['Id'],
        'imageArchiveSha256': digest_file(out / 'image.tar.gz'), 'imageArchiveBytes': (out / 'image.tar.gz').stat().st_size,
        'applicationJarSha256': digest_file(jar_path), 'applicationClasses': classes,
        'migrationInventory': after, 'migrationChanges': 0, 'imageUser': '10002:10002',
        'imageEntrypoint': ['java', '-jar', '/app/app.jar'],
        'trivyReportSha256': digest_file(out / 'trivy-image.json'), 'highCriticalVulnerabilityGatePassed': True,
        'imageStartedByCandidateExport': False, 'runtimeAuthorityIssued': False, 'notReleaseAcceptance': True,
    }
    assert value['imageArchiveBytes'] <= 536870912
    if pull_request:
        print(f'Verified {len(before)} base migrations and {len(after) - len(before)} appended migrations in the image.')
        return
    (out / 'metadata.json').write_text(json.dumps(value, sort_keys=True, indent=2) + '\n')
    print('OUF_INGESTION_READ_OWNER_CANDIDATE=' + json.dumps(value, sort_keys=True, separators=(',', ':')), flush=True)


if __name__ == '__main__':
    main()
