import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { setTimeout as sleep } from 'node:timers/promises';
import { promisify } from 'node:util';
import { concept, conceptProperty, coordinates, geometryProperty, latitudeProperty, property, rowEvidence, source, startFixture } from './predecessor-fixture.mjs';

const exec = promisify(execFile);
const [scratch, name] = process.argv.slice(2);
const base = 'http://127.0.0.1:18133';
const fixtureDir = scratch + '/fixture';
const read = async file => (await readFile(scratch + '/' + file, 'utf8')).trim();
const docker = async (...args) => (await exec('docker', args, { timeout: 50000 })).stdout.trim();
const sql = async (query, readOnly = true) => (await exec('psql', ['-XqAt', '-v', 'ON_ERROR_STOP=1', '-c', query], {
  timeout: 8000, env: { ...process.env, PGOPTIONS: `-c default_transaction_read_only=${readOnly ? 'on' : 'off'} -c search_path=ouf_ingestion,public` },
})).stdout.trim();

assert.equal(await sql("select current_setting('server_version_num')::int / 10000"), '17');
assert.equal(await sql("select to_regnamespace('ouf_ingestion') is null"), 't', 'expected empty module database');
const fixture = await startFixture(fixtureDir);
let running;

async function waitFor(label, condition) {
  console.log(label);
  const deadline = Date.now() + 120000;
  while (Date.now() < deadline) {
    if (fixture.error) throw fixture.error;
    assert.equal(await docker('inspect', '-f', '{{.State.Status}}', running), 'running', label);
    const result = await condition();
    if (result) return result;
    await sleep(500);
  }
  throw new Error('Timed out: ' + label);
}

async function start(role, restart = false, futureMigrations = 0) {
  running = name + '-' + role;
  const image = await read((role === 'old' ? 'old' : 'new') + '.id');
  if (restart) {
    await docker('start', running);
  } else {
    const { PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD } = process.env;
    await docker('run', '-d', '--name', running, '--network', 'host', '-v', fixtureDir + ':/fixture:ro',
      '-e', `OUF_ING_DB_URL=jdbc:postgresql://${PGHOST}:${PGPORT}/${PGDATABASE}`,
      '-e', 'OUF_ING_DB_USER=' + PGUSER, '-e', 'OUF_ING_DB_PASSWORD=' + PGPASSWORD, image,
      '--server.address=127.0.0.1', '--server.port=18133', '--spring.flyway.enabled=true',
      '--spring.flyway.ignore-migration-patterns=*:future',
      ...(role === 'off' ? ['--ouf.ingestion.provenance.row.enabled=false'] : []),
      ...(role === 'enabled' ? ['--ouf.ingestion.provenance.row.enabled=true'] : []),
      ...(role === 'next' ? ['--spring.flyway.locations=classpath:db/migration,filesystem:/fixture/next-migration'] : []),
      ...fixture.args);
  }
  assert.equal(await docker('inspect', '-f', '{{.Image}}', running), image);
  await waitFor(`Readiness of ${role}${restart ? ' after return' : ''}`, async () => {
    let response;
    try { response = await fetch(base + '/actuator/health/readiness', { signal: AbortSignal.timeout(2000) }); }
    catch (error) {
      if (error.cause?.code === 'ECONNREFUSED' || error.name === 'TimeoutError') return false;
      throw error;
    }
    if (response.status === 503) return false;
    assert.equal(response.status, 200);
    const health = await response.json();
    if (health.status !== 'UP') return false;
    if (role !== 'old' || restart) {
      const details = health.components.ingestionReadiness.details;
      assert.equal(details.schemaCompatibility, futureMigrations ? 'FUTURE_MIGRATIONS_PRESENT' : 'EXACT');
      assert.equal(details.futureMigrations, futureMigrations);
    }
    return true;
  });
}

async function history(role, extraScripts = []) {
  const rows = JSON.parse(await sql(`select json_agg(h order by installed_rank) from flyway_schema_history h`));
  assert.ok(rows.every(row => row.success), 'failed migration');
  const scripts = rows.filter(row => row.type === 'SQL').map(row => row.script).sort();
  const expected = (await read(role + '.migrations')).split('\n').concat(extraScripts).sort();
  assert.deepEqual(scripts, expected, role + ' migration history');
  console.log(`${role} schema V${rows.at(-1).version}, ${scripts.length} SQL migrations`);
  return rows;
}

async function record(publication, expected, attempts) {
  // The only interpolated SQL value is the publication UUID generated in the fixture.
  const query = `select row_to_json(record) from (
    select r.run_id, r.state as run_state, p.state as partition_state, h.handoff_id,
           h.idempotency_key, h.payload_json, h.attempts, h.state, h.last_error_code,
           h.downstream_receipt_ref, h.delivery_started_at, w.committed_handoff_id
    from ing_run r left join ing_partition p using(run_id)
    left join handoff_outbox h using(run_id,partition_key)
    left join ing_watermark w on w.source_id=r.source_id and w.partition_key=p.partition_key
    where r.publication_id='${publication}'
  ) record`;
  return waitFor('Outbox ' + expected + ' for ' + publication, async () => {
    const row = await sql(query);
    if (!row) return false;
    const result = JSON.parse(row); // Multiple rows for the single CSV record also fail.
    assert.ok(!['FAILED', 'PAUSED', 'ABORTED'].includes(result.run_state), result.run_state);
    if (result.state !== expected) return false;
    if (attempts !== undefined && result.attempts !== attempts) return false;
    if (expected === 'ACKED' && result.run_state !== 'SUCCEEDED') return false;
    return result;
  });
}

function verifyAck(row, attempts, value) {
  assert.equal(row.partition_state, 'SUCCEEDED');
  assert.equal(row.attempts, attempts);
  assert.equal(row.payload_json.canonicalPayload[property], value);
  assert.equal(row.payload_json.ingestionRunId, row.run_id);
  assert.equal(row.payload_json.handoffId, row.handoff_id);
  assert.equal(row.downstream_receipt_ref, 'udp://handoffs/' + row.handoff_id);
  assert.equal(row.committed_handoff_id, row.handoff_id);
}

async function verifyRead(operation, runs, candidate = false) {
  const items = await fixture.read(base, operation);
  assert.deepEqual(items.map(r => [r.source_ref, r.publication_id, r.job_ref, r.run_state]),
    runs.map(([publication, row]) => [source, publication, row.run_id, 'SUCCEEDED']), operation);
  if (candidate) {
    for (const row of items) {
      assert.equal(row.runState, 'COMPLETED');
      assert.equal(row.recoveryAction, 'TERMINAL');
      assert.equal(row.udpHandoffConfirmed, true);
      assert.equal(row.typeCode, 'PLACE');
    }
  }
}

function verifyCandidateValues(row, body) {
  const { canonicalPayload: payload } = row.payload_json;
  assert.equal(payload[latitudeProperty], '45.650123456789012345');
  assert.equal(payload[conceptProperty], concept);
  assert.deepEqual(payload[geometryProperty], {
    crs: 'EPSG:4326', geoJson: { type: 'Point', coordinates: coordinates.map(Number) },
  });
  // Inspect the original numeric tokens before JSON.parse can round them to a JS Number.
  const tokens = body.match(/"coordinates"\s*:\s*\[([^\]]+)\]/)?.[1].split(',').map(value => value.trim());
  assert.deepEqual(tokens, coordinates.map(value => String(Number(value))));
}

try {
  await start('old');
  const oldHistory = await history('old');
  const first = fixture.publish(1, 'Library');
  const baseline = await record(first, 'ACKED');
  verifyAck(baseline, 1, 'Library');
  assert.equal(Object.hasOwn(baseline.payload_json, 'propertyProvenance'), false);
  await docker('stop', '-t', '35', running);

  await start('new');
  const upgradedHistory = await history('new');
  const rollbackMigrations = upgradedHistory.length - oldHistory.length;
  assert.deepEqual(upgradedHistory.slice(0, oldHistory.length), oldHistory, 'candidate changed the predecessor migrations');
  assert.equal(oldHistory.at(-1).version, '23');
  assert.equal(upgradedHistory.at(-1).version, '25');
  await verifyRead('status', [[first, baseline]], true);
  await verifyRead('history', [[first, baseline]], true);
  fixture.dropLakeReceipt = true;
  const second = fixture.publish(2, 'Station', '45.6501234567890123450', rowEvidence);
  const pending = await record(second, 'READY', 0);
  const provenance = { version: 1, row: rowEvidence };
  assert.deepEqual(pending.payload_json.propertyProvenance, provenance);
  assert.equal(pending.payload_json.publicationRef, pending.payload_json.contractRefs.bundleRef);
  for (const evidence of Object.values(rowEvidence))
    assert.equal(Object.hasOwn(pending.payload_json.canonicalPayload, evidence.sourceField), false);
  assert.deepEqual(fixture.normalizedObjects.get(pending.run_id)?.propertyProvenance, provenance);
  const raw = fixture.rawObjects.get(pending.payload_json.rawObjectRef);
  assert.equal(raw?.placeTypeCode, 'ST');
  assert.equal(raw?.geometry, `POINT (${coordinates.join(' ')})`);
  assert.equal(pending.delivery_started_at, null, 'disabled delivery consumed the retry window');
  assert.equal(fixture.reconciledWrite, true);
  assert.ok(fixture.referenceBatches >= 2, 'candidate must verify pins before processing and on retry');
  assert.equal(pending.committed_handoff_id, baseline.handoff_id, 'watermark advanced without ACK');
  assert.ok(pending.idempotency_key);
  await sleep(1100);
  assert.deepEqual(fixture.rowAttempts, [], 'ROW sent with default configuration');
  assert.deepEqual(fixture.deliveries, [baseline.payload_json]);
  await docker('stop', '-t', '35', running);

  await start('off');
  await sleep(1100);
  const stillPending = await record(second, 'READY', 0);
  assert.deepEqual(stillPending.payload_json, pending.payload_json);
  assert.equal(stillPending.delivery_started_at, null);
  assert.deepEqual(fixture.rowAttempts, [], 'ROW sent with explicit disablement');
  assert.deepEqual(fixture.deliveries, [baseline.payload_json]);
  console.log('PASS ING-01: default and explicit disablement preserve a staged ROW without sending.');

  const invalidValue = 'fixture-invalid-authorization-code';
  const invalidRow = { ...rowEvidence, sourceUrl: {
    ...rowEvidence.sourceUrl, value: rowEvidence.sourceUrl.value + '?%61uthorization_code=' + invalidValue,
  } };
  const invalid = fixture.publish(3, 'Rejected', undefined, invalidRow, 'source-row-invalid');
  await waitFor('ING-02 rejects editorial credentials with emission disabled', async () => {
    return await sql(`select count(*)=1 from ing_run r join ing_quarantine q using(run_id)
      where r.publication_id='${invalid}' and r.state='PAUSED' and q.reason_code='ING_PROVENANCE_URL_INVALID'
        and not exists(select 1 from handoff_outbox h where h.run_id=r.run_id)
        and not exists(select 1 from lake_write_evidence e where e.run_id=r.run_id)`) === 't';
  });
  assert.equal(await sql(`select not exists(
      select 1 from operational_event e join ing_run r using(run_id)
      where r.publication_id='${invalid}' and strpos(to_jsonb(e)::text,'${invalidValue}')>0
    ) and not exists(
      select 1 from audit_event a join ing_run r using(correlation_id)
      where r.publication_id='${invalid}' and strpos(to_jsonb(a)::text,'${invalidValue}')>0
    ) and not exists(
      select 1 from ing_quarantine q join ing_run r using(run_id)
      where r.publication_id='${invalid}' and strpos(to_jsonb(q)::text,'${invalidValue}')>0
    )`), 't');
  assert.equal((await docker('logs', running)).includes(invalidValue), false);
  assert.deepEqual(fixture.rowAttempts, []);
  await docker('stop', '-t', '35', running);

  // The CI fixture authorizes this synthetic profile only. The site flag is governed by its D-080 receipt.
  fixture.rowRoute = 'missing';
  await start('enabled');
  const missing = await record(second, 'FAILED_RETRYABLE', 1);
  assert.equal(missing.last_error_code, 'ING_EXECUTION_GATEWAY_404');
  assert.equal(missing.committed_handoff_id, baseline.handoff_id);
  verifyCandidateValues(missing, fixture.rowAttempts[0].bodyText);
  assert.equal(fixture.acceptedHandoffs.has(pending.handoff_id), false);
  const [recovering] = await fixture.read(base, 'status');
  assert.equal(recovering.job_ref, pending.run_id);
  assert.equal(recovering.recoveryAction, 'AUTOMATIC_RETRY');
  assert.ok(Number.isFinite(Date.parse(recovering.retryAt)));
  assert.equal(recovering.udpHandoffConfirmed, false);
  await docker('stop', '-t', '35', running);

  fixture.rowRoute = 'compatible';
  assert.equal(await fixture.verifyRowCapability(), true);
  fixture.rowRoute = 'incompatible';
  await start('enabled', true);
  const unavailable = await record(second, 'FAILED_RETRYABLE', 2);
  assert.equal(unavailable.last_error_code, 'ING_EXECUTION_GATEWAY_503');
  assert.equal(unavailable.delivery_started_at, missing.delivery_started_at);
  assert.equal(fixture.acceptedHandoffs.has(pending.handoff_id), false);
  await docker('stop', '-t', '35', running);

  fixture.rowRoute = 'compatible';
  await start('off', true);
  await waitFor('ROW retry becomes due while emission is disabled', async () =>
    await sql(`select next_attempt_at<=clock_timestamp() from handoff_outbox
      where handoff_id='${pending.handoff_id}'`) === 't');
  await sleep(1100);
  assert.equal(fixture.rowAttempts.length, 2, 'ROW retried with emission disabled');
  assert.equal((await record(second, 'FAILED_RETRYABLE', 2)).delivery_started_at, missing.delivery_started_at);
  await docker('stop', '-t', '35', running);

  fixture.rowRoute = 'incompatible';
  await start('old', true, rollbackMigrations);
  assert.deepEqual(await history('new'), upgradedHistory, 'Flyway history changed on return');
  const third = fixture.publish(4, 'Museum', undefined, undefined, 'source-legacy-during-return');
  const afterReturn = await record(third, 'ACKED', 1);
  verifyAck(afterReturn, 1, 'Museum');
  const [oldStatus] = await fixture.read(base, 'status');
  assert.equal(oldStatus.job_ref, pending.run_id);
  assert.equal(oldStatus.udpHandoffConfirmed, false);
  assert.deepEqual(fixture.deliveries, [baseline.payload_json, afterReturn.payload_json]);
  assert.equal(fixture.rowAttempts.length, 2);
  assert.equal(fixture.acceptedHandoffs.has(pending.handoff_id), false);
  assert.deepEqual((await record(second, 'FAILED_RETRYABLE', 2)).payload_json, pending.payload_json);
  await docker('stop', '-t', '35', running);

  const newEvidence = { ...rowEvidence, consultedOn: { ...rowEvidence.consultedOn, value: '2026-11-27' } };
  const approved = fixture.publish(5, 'New observation', undefined, newEvidence);
  fixture.rowRoute = 'compatible';
  fixture.dropRowReceipt = true;
  await start('enabled', true);
  const lost = await record(second, 'FAILED_RETRYABLE', 3);
  assert.equal(lost.last_error_code, 'ING_EXECUTION_GATEWAY_UNAVAILABLE');
  assert.equal(lost.committed_handoff_id, baseline.handoff_id);
  assert.equal(lost.delivery_started_at, missing.delivery_started_at);
  assert.equal(fixture.acceptedHandoffs.has(pending.handoff_id), true);
  await docker('stop', '-t', '35', running);

  // Make the saved retry due without changing its budget, identity or payload.
  await sql(`update handoff_outbox set next_attempt_at=clock_timestamp()
    where handoff_id='${pending.handoff_id}' and state='FAILED_RETRYABLE' and attempts=3`, false);
  await start('enabled', true);
  const retried = await record(second, 'ACKED', 4);
  assert.equal(await sql(`select count(*) from lake_write_evidence where run_id='${retried.run_id}'
    and cause_code='ING_LAKE_TRANSPORT_UNCONFIRMED' and receipt_ref is not null`), '1');
  assert.equal(retried.payload_json.handoffId, pending.handoff_id);
  assert.equal(retried.downstream_receipt_ref, 'udp://handoffs/' + pending.handoff_id);
  assert.deepEqual(retried.payload_json, pending.payload_json);
  assert.equal(retried.idempotency_key, pending.idempotency_key);
  assert.equal(retried.delivery_started_at, missing.delivery_started_at);
  const attempts = fixture.rowAttempts.filter(attempt => attempt.handoffId === retried.handoff_id);
  assert.deepEqual(attempts.map(attempt => attempt.route), ['missing', 'incompatible', 'compatible', 'compatible']);
  for (const attempt of attempts) {
    assert.equal(attempt.bodyText, attempts[0].bodyText);
    assert.equal(attempt.key, pending.idempotency_key);
  }
  const fresh = await record(approved, 'ACKED', 1);
  verifyAck(fresh, 1, 'New observation');
  assert.notEqual(fresh.payload_json.publicationRef, pending.payload_json.publicationRef);
  assert.deepEqual(fresh.payload_json.propertyProvenance, { version: 1, row: newEvidence });
  assert.equal(fixture.acceptedHandoffs.size, 4, 'one effect for each of the four accepted handoffs');
  await verifyRead('history', [[approved, fresh], [second, retried], [first, baseline]], true);
  console.log('PASS ING-03/04/05: dedicated retry, predecessor isolation, same payload after lost ACK, and new publication.');

  await docker('stop', '-t', '35', running);
  await start('old', true, rollbackMigrations);
  fixture.holdAck = true;
  const fourth = fixture.publish(6, 'Archive');
  const held = await record(fourth, 'FAILED_RETRYABLE');
  assert.match(held.run_id, /^[0-9a-f-]{36}$/);
  // Advance only the CI fixture's existing timer. The predecessor must detect exhaustion and write the pause itself.
  await sql(`update handoff_outbox set delivery_started_at=clock_timestamp()-interval '25 hours'
    where run_id='${held.run_id}' and state='FAILED_RETRYABLE'`, false);
  const expectedDeadlineMs = await waitFor('Predecessor pauses an exhausted legacy handoff on the upgraded schema', async () => {
    return await sql(`select floor(extract(epoch from r.paused_at+interval '24 hours')*1000)::bigint
      from ing_run r join handoff_outbox h using(run_id)
      where r.run_id='${held.run_id}' and r.state='PAUSED' and r.failure_code='ING_HANDOFF_BLOCKED'
        and r.paused_at is not null
        and h.state='FAILED_TERMINAL' and h.delivery_stop_reason='ING_HANDOFF_BUDGET_EXHAUSTED' and h.attempts=1`);
  });
  const [predecessorPause] = await fixture.read(base, 'status');
  assert.equal(predecessorPause.job_ref, held.run_id);
  assert.equal(predecessorPause.run_state, 'PAUSED');
  assert.equal(Date.parse(predecessorPause.decisionDeadline), Number(expectedDeadlineMs));
  await docker('stop', '-t', '35', running);
  await start('new', true);
  let firstDeadline;
  for (const operation of ['status', 'history', 'status', 'history']) {
    const items = await fixture.read(base, operation);
    const row = items.find(item => item.job_ref === held.run_id);
    assert.ok(row, operation);
    assert.equal(row.runId, held.run_id);
    assert.equal(row.recoveryAction, 'HUMAN_RESUME_OR_ABORT');
    assert.equal(Date.parse(row.decisionDeadline), Number(expectedDeadlineMs));
    assert.equal(Object.hasOwn(row, 'reviewUrl'), false);
    firstDeadline ??= row.decisionDeadline;
    assert.equal(row.decisionDeadline, firstDeadline);
  }
  console.log('PASS: predecessor pause has a stable decision deadline in status and history.');

  // Pause a different source before any lake/outbox effect, then give its retry to the predecessor.
  fixture.holdAck = false;
  fixture.holdObjectRead = true;
  const fifth = fixture.publish(7, 'Theatre', undefined, rowEvidence, 'source-row-retry');
  const acquisition = async publication => {
    const row = await sql(`select row_to_json(attempt) from (
      select r.state, r.failure_code, r.phase, p.checkpoint_json, p.lease_generation, p.retry_code,
        (select count(*) from handoff_outbox h where h.run_id=r.run_id) as handoffs,
        (select count(*) from lake_write_evidence e where e.run_id=r.run_id) as lake_writes
      from ing_run r join ing_partition p using(run_id) where r.publication_id='${publication}'
    ) attempt`);
    return row ? JSON.parse(row) : {};
  };
  const waiting = await waitFor('Candidate durably defers ROW acquisition before staging a handoff', async () => {
    const row = await acquisition(fifth);
    return row.state === 'RUNNING' && row.retry_code === 'ING_EXECUTION_GATEWAY_503' && row;
  });
  assert.equal(waiting.phase, 'MANAGED_ONCE');
  assert.equal(waiting.handoffs, 0);
  assert.equal(waiting.lake_writes, 0);
  await docker('stop', '-t', '35', running);

  fixture.holdObjectRead = false;
  const objectReads = fixture.objectReads;
  await start('old', true, rollbackMigrations);
  const fenced = await waitFor('Predecessor claims the ROW retry and pauses before acquisition', async () => {
    const row = await acquisition(fifth);
    assert.equal(row.handoffs ?? 0, 0);
    assert.equal(row.lake_writes ?? 0, 0);
    return row.state === 'PAUSED' && row;
  });
  assert.equal(fenced.failure_code, 'ING_EXECUTION_PROFILE_INVALID');
  assert.ok(fenced.lease_generation > waiting.lease_generation);
  assert.deepEqual(fenced.checkpoint_json, waiting.checkpoint_json);
  assert.equal(fixture.objectReads, objectReads);

  const legacyPosts = fixture.deliveries.length;
  const rowPosts = fixture.rowAttempts.length;
  const duringRollback = fixture.publish(8, 'Gallery', undefined, rowEvidence, 'source-row-first-seen-on-rollback');
  const freshFence = await waitFor('Predecessor pauses a newly discovered ROW publication before acquisition', async () => {
    const row = await acquisition(duringRollback);
    assert.equal(fixture.objectReads, objectReads);
    assert.equal(row.handoffs ?? 0, 0);
    assert.equal(row.lake_writes ?? 0, 0);
    return row.state === 'PAUSED' && row;
  });
  assert.equal(freshFence.failure_code, 'ING_EXECUTION_PROFILE_INVALID');
  assert.equal(freshFence.phase, 'MANAGED_ONCE');
  assert.equal(fixture.deliveries.length, legacyPosts);
  assert.equal(fixture.rowAttempts.length, rowPosts);
  await docker('stop', '-t', '35', running);

  const nextVersion = String(Number(upgradedHistory.at(-1).version.split('.')[0]) + 1);
  assert.match(nextVersion, /^\d+$/);
  const probe = 'V' + nextVersion + '__ci_predecessor_return_probe.sql';
  await mkdir(fixtureDir + '/next-migration');
  await writeFile(fixtureDir + '/next-migration/' + probe,
    'CREATE TABLE ouf_ingestion.ci_predecessor_return_probe (id integer PRIMARY KEY);\n');
  // The added Flyway location applies the probe, while readiness still uses the candidate's migration manifest.
  await start('next', false, 1);
  const nextHistory = await history('new', [probe]);
  assert.deepEqual(nextHistory.slice(0, -1), upgradedHistory, 'synthetic release changed the candidate prefix');
  assert.equal(nextHistory.at(-1).version, nextVersion);
  assert.equal(await sql("select to_regclass('ouf_ingestion.ci_predecessor_return_probe') is not null"), 't');
  await docker('stop', '-t', '35', running);
  await start('new', true, 1);
  assert.deepEqual(await history('new', [probe]), nextHistory, 'history changed after candidate restart');
  console.log('PASS: candidate ready after next-release migration (FUTURE_MIGRATIONS_PRESENT, 1).');
} catch (error) {
  // Keep failure evidence to schema versions, states and owner error codes.
  for (const query of [
    'select version, success from flyway_schema_history where version is not null order by installed_rank desc limit 1',
    'select state, failure_code from ing_run order by created_at limit 10',
    'select state, attempts, last_error_code from handoff_outbox order by created_at limit 10',
  ]) {
    const facts = await sql(query).catch(() => 'unavailable');
    console.error(query + '\n' + facts);
  }
  throw error;
} finally {
  fixture.close();
}
