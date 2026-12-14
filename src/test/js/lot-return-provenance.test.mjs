import assert from 'node:assert/strict';
import test from 'node:test';
import { verifyImages } from './lot-return-provenance.mjs';

const frozen = '05ec4f69a2b5f216e45b2dd1403c34d75da576c8';
const candidate = 'a'.repeat(40);
const checkout = { head: candidate, tree: 'f'.repeat(40) };

function image(source, digit) {
  const tested = digit.repeat(40);
  const id = 'sha256:' + digit.repeat(64);
  return {
    manifest: {
      schema: 'ouf.ingestion-tested-image.v1', repository: 'GioNob/ouf-ingestion-runtime',
      reviewedSourceCommit: source, testedCommit: tested, testedTree: checkout.tree,
      imageRevisionLabel: tested, imageId: id, qualifiedInCiOnly: true,
      targetApplyAuthorized: false, humanBudgetGranted: false, releaseAcceptance: false
    },
    id, revision: tested
  };
}

test('PR merge labels differ from both reviewed heads', () => {
  const old = image(frozen, '1'), next = image(candidate, '2');
  verifyImages(old, next, checkout);
  verifyImages(old, next, { ...checkout, head: next.revision, reviewed: candidate });
  assert.throws(() => verifyImages(old, next, { ...checkout, head: next.revision }));
  assert.throws(() => verifyImages(old, next, { ...checkout, head: '3'.repeat(40), reviewed: candidate }));
  assert.throws(() => verifyImages(old, next, { ...checkout, tree: '4'.repeat(40) }));
});

for (const role of ['predecessor', 'candidate']) {
  test(role + ' rejects inconsistent provenance even with a plausible label', () => {
    const old = image(frozen, '1'), next = image(candidate, '2');
    const entry = role === 'predecessor' ? old : next;
    for (const change of [
      { reviewedSourceCommit: 'b'.repeat(40) }, { testedCommit: 'c'.repeat(40) },
      { imageRevisionLabel: entry.manifest.reviewedSourceCommit }, { imageId: 'sha256:' + 'd'.repeat(64) },
      { schema: 'other' }, { repository: 'other' }, { qualifiedInCiOnly: false },
      { targetApplyAuthorized: true }, { humanBudgetGranted: true }, { releaseAcceptance: true }
    ]) {
      const saved = entry.manifest;
      entry.manifest = { ...saved, ...change };
      assert.throws(() => verifyImages(old, next, checkout), Object.keys(change)[0]);
      entry.manifest = saved;
    }
    entry.revision = entry.manifest.reviewedSourceCommit;
    assert.throws(() => verifyImages(old, next, checkout));
  });
}

test('same image under two references is not a return drill', () => {
  const old = image(frozen, '1'), next = image(candidate, '2');
  next.id = next.manifest.imageId = old.id;
  assert.throws(() => verifyImages(old, next, checkout));
});

test('direct CI builds can have equal reviewed and tested commits', () => {
  const old = image(frozen, '1'), next = image(candidate, '2');
  for (const entry of [old, next]) {
    entry.manifest.testedCommit = entry.manifest.imageRevisionLabel = entry.revision = entry.manifest.reviewedSourceCommit;
  }
  verifyImages(old, next, checkout);
  assert.throws(() => verifyImages({ ...old, manifest: undefined }, next, checkout));
  assert.throws(() => verifyImages(old, { ...next, revision: undefined }, checkout));
  assert.throws(() => verifyImages(old, { ...next, id: undefined }, checkout));
});
