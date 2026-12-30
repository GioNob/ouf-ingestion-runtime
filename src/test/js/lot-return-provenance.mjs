import assert from 'node:assert/strict';

const frozenSource = '05ec4f69a2b5f216e45b2dd1403c34d75da576c8';
const sha = /^[a-f0-9]{40}$/;

// Inputs come from two trusted module-ci artifacts and independent local Docker inspections.
function verifyImage({ manifest, id, revision }, reviewed) {
  assert.equal(manifest.schema, 'ouf.ingestion-tested-image.v1');
  assert.equal(manifest.repository, 'GioNob/ouf-ingestion-runtime');
  assert.equal(manifest.qualifiedInCiOnly, true);
  assert.equal(manifest.targetApplyAuthorized, false);
  assert.equal(manifest.humanBudgetGranted, false);
  assert.equal(manifest.releaseAcceptance, false);
  assert.match(reviewed, sha);
  assert.equal(manifest.reviewedSourceCommit, reviewed);
  assert.match(manifest.testedCommit, sha);
  assert.match(manifest.testedTree, sha);
  assert.equal(manifest.imageRevisionLabel, manifest.testedCommit);
  assert.equal(revision, manifest.testedCommit);
  assert.match(id, /^sha256:[a-f0-9]{64}$/);
  assert.equal(id, manifest.imageId);
}

export function verifyImages(old, candidate, { head, tree, reviewed = head }) {
  verifyImage(old, frozenSource);
  verifyImage(candidate, reviewed);
  assert.notEqual(reviewed, frozenSource);
  assert.notEqual(old.id, candidate.id);
  assert.notEqual(old.manifest.testedCommit, candidate.manifest.testedCommit);
  // Maven runs against this checkout. CI may check out the tested PR merge.
  assert.ok(head === reviewed || head === candidate.manifest.testedCommit);
  assert.equal(tree, candidate.manifest.testedTree);
}
