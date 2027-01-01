import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { setTimeout as sleep } from 'node:timers/promises';
import { promisify } from 'node:util';
import { concept, conceptProperty, coordinates, geometryProperty, latitudeProperty, property, rowEvidence, source,
  startFixture, verticalReturnCsvSource } from './predecessor-fixture.mjs';

const exec = promisify(execFile);
const [scratch, name] = process.argv.slice(2);
const base = 'http://127.0.0.1:18133';
const gatewayPort = 18134;
const fixtureDir = scratch + '/fixture';
const read = async file => (await readFile(scratch + '/' + file, 'utf8')).trim();
const migrationVersions = async role => (await read(role + '.migrations')).split(/\r?\n/).map(script => {
  const match = /^V([0-9]+(?:[._][0-9]+)*)__.+\.sql$/.exec(script);
  assert.ok(match, `Invalid ${role} migration filename: ${script}`);
  return match[1].replaceAll('_', '.');
}).sort((a, b) => a.localeCompare(b, 'en', { numeric: true }));
const oldVersions = await migrationVersions('old');
const newVersions = await migrationVersions('new');
const docker = async (...args) => (await exec('docker', args, { timeout: 50000 })).stdout.trim();
const sql = async (query, readOnly = true) => (await exec('psql', ['-XqAt', '-v', 'ON_ERROR_STOP=1', '-c', query], {
  timeout: 8000, env: { ...process.env, PGOPTIONS: `-c default_transaction_read_only=${readOnly ? 'on' : 'off'} -c search_path=ouf_ingestion,public` },
})).stdout.trim();

assert.equal(await sql("select current_setting('server_version_num')::int / 10000"), '17');
assert.equal(await sql("select to_regnamespace('ouf_ingestion') is null"), 't', 'expected empty module database');
const fixture = await startFixture(fixtureDir);
let running;

async function reportReadinessFailure() {
  // Never print response bodies, log messages or exec errors (they may include credentials).
  try {
    const response = await fetch(base + '/actuator/health/readiness', { signal: AbortSignal.timeout(2000) });
    const health = await response.json().catch(() => null);
    const component = health?.components?.ingestionReadiness;
    const status = value => ['UP', 'DOWN', 'OUT_OF_SERVICE', 'UNKNOWN'].includes(value) ? value : 'unavailable';
    const reason = component?.details?.reason;
    console.error('Readiness', response.status, status(health?.status), 'ingestionReadiness', status(component?.status),
      ['ING_SCHEMA_COMPATIBILITY_FAILED', 'ING_DB_READINESS_FAILED'].includes(reason) ? reason : 'no known reason');
  } catch {
    console.error('Readiness unavailable');
  }
  try {
    const { stdout, stderr } = await exec('docker', ['logs', '--tail', '250', running], { timeout: 5000 });
    const errors = (stdout + '\n' + stderr).match(/\b(?:[A-Z][A-Za-z0-9]{0,80}(?:Exception|Error)|ERROR|FATAL)\b/g) ?? [];
    console.error('Recent container error types', errors.slice(-10).join(', ') || 'none found');
  } catch {
    console.error('Container diagnostics unavailable');
  }
}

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
  const verticalRuntime = role === 'vertical' || role === 'next';
  if (restart) {
    await docker('start', running);
  } else {
    const { PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD } = process.env;
    await docker('run', '-d', '--name', running, '--network', 'host', '-v', fixtureDir + ':/fixture:ro',
      '-e', `OUF_ING_DB_URL=jdbc:postgresql://${PGHOST}:${PGPORT}/${PGDATABASE}`,
      '-e', 'OUF_ING_DB_USER=' + PGUSER, '-e', 'OUF_ING_DB_PASSWORD=' + PGPASSWORD, image,
      '--server.address=127.0.0.1', '--server.port=18133', '--spring.flyway.enabled=true',
      '--spring.flyway.ignore-migration-patterns=*:future',
      ...(role === 'new' ? ['--ouf.ingestion.recovery.probe-poll=PT1S'] : []),
      ...(role === 'off' ? ['--ouf.ingestion.provenance.row.enabled=false'] : []),
      ...(role === 'enabled' ? ['--ouf.ingestion.provenance.row.enabled=true'] : []),
      ...(role === 'next' ? ['--spring.flyway.locations=classpath:db/migration,filesystem:/fixture/next-migration'] : []),
      '--ouf.ingestion.activation.gateway-url=http://127.0.0.1:' + (verticalRuntime ? gatewayPort : fixture.port),
      '--ouf.ingestion.vertical.enabled=' + verticalRuntime,
      '--ouf.ingestion.vertical.schema-change-enabled=' + verticalRuntime,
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
    const details = health.components.ingestionReadiness.details;
    assert.equal(details.schemaVersion, (role === 'old' ? oldVersions : newVersions).at(-1));
    assert.equal(details.schemaCompatibility, futureMigrations ? 'FUTURE_MIGRATIONS_PRESENT' : 'EXACT');
    assert.equal(details.futureMigrations, futureMigrations);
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

async function verticalEvidence() {
  const result = {};
  for (const table of ['api_cursor', 'api_page', 'api_event', 'api_delivery', 'api_occurrence', 'api_schema_notice', 'api_time_zero']) {
    result[table] = JSON.parse(await sql(`select coalesce(jsonb_agg(to_jsonb(t) order by to_jsonb(t)), '[]') from ${table} t`));
  }
  return result;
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
  console.log('Future SQL migrations for predecessor:', rollbackMigrations);
  assert.deepEqual(upgradedHistory.slice(0, oldHistory.length), oldHistory, 'candidate changed the predecessor migrations');
  assert.equal(oldHistory.at(-1).version, oldVersions.at(-1));
  assert.deepEqual(upgradedHistory.slice(oldHistory.length).map(row => row.version), newVersions.slice(oldVersions.length));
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
  const archiveStart = fixture.deliveryBodies.length;
  const acceptedBeforeArchive = fixture.acceptedHandoffs.size;
  const fourth = fixture.publish(6, 'Archive');
  const held = await record(fourth, 'FAILED_RETRYABLE', 1);
  assert.ok(held.idempotency_key);
  const archiveBody = fixture.deliveryBodies[archiveStart];
  assert.deepEqual(JSON.parse(archiveBody), held.payload_json);
  assert.equal(held.last_error_code, 'ING_EXECUTION_GATEWAY_503');
  assert.match(held.run_id, /^[0-9a-f-]{36}$/);
  // Advance only the CI fixture's existing timer. The predecessor must detect exhaustion and write the pause itself.
  await sql(`update handoff_outbox set delivery_started_at=clock_timestamp()-interval '25 hours'
    where run_id='${held.run_id}' and state='FAILED_RETRYABLE'`, false);
  const pausedAt = await waitFor('Predecessor pauses an exhausted legacy handoff on the upgraded schema', async () => {
    return await sql(`select floor(extract(epoch from r.paused_at)*1000)::bigint
      from ing_run r join handoff_outbox h using(run_id)
      where r.run_id='${held.run_id}' and r.state='PAUSED' and r.failure_code='ING_HANDOFF_BLOCKED'
        and r.paused_at is not null
        and h.state='FAILED_TERMINAL' and h.delivery_stop_reason='ING_HANDOFF_BUDGET_EXHAUSTED' and h.attempts=1
        and h.last_error_code='ING_EXECUTION_GATEWAY_503'`);
  });
  const pausedMs = Number(pausedAt);
  const [predecessorPause] = await fixture.read(base, 'status');
  assert.equal(predecessorPause.job_ref, held.run_id);
  assert.equal(predecessorPause.run_state, 'PAUSED');
  // The predecessor already schedules automatic recovery. The upgrade must keep the same retry time.
  assert.equal(predecessorPause.recoveryAction, 'AUTOMATIC_RETRY');
  assert.equal(Date.parse(predecessorPause.retryAt), pausedMs + 15 * 60_000);
  assert.equal(Object.hasOwn(predecessorPause, 'decisionDeadline'), false);
  await docker('stop', '-t', '35', running);
  await start('new', true);
  const firstRetry = predecessorPause.retryAt;
  for (const operation of ['status', 'history', 'status', 'history']) {
    const items = await fixture.read(base, operation);
    const row = items.find(item => item.job_ref === held.run_id);
    assert.ok(row, operation);
    assert.equal(row.runId, held.run_id);
    assert.equal(row.run_state, 'PAUSED');
    assert.equal(row.udpHandoffConfirmed, false);
    assert.equal(row.recoveryAction, 'AUTOMATIC_RETRY');
    assert.equal(row.optionalDecision, 'RESUME_OR_ABORT');
    assert.equal(Date.parse(row.retryAt), pausedMs + 15 * 60_000);
    assert.equal(row.retryAt, firstRetry);
    assert.equal(Object.hasOwn(row, 'decisionDeadline'), false);
    assert.equal(Object.hasOwn(row, 'scheduleDecisionDeadline'), false);
    assert.equal(Object.hasOwn(row, 'reviewUrl'), false);
  }
  assert.deepEqual(fixture.deliveryBodies.slice(archiveStart), [archiveBody]);
  assert.equal(fixture.acceptedHandoffs.has(held.handoff_id), false);
  assert.equal(held.committed_handoff_id, fresh.handoff_id);

  // Age only the pause. The probe must respect Retry-After, open its own session and renew the outbox.
  fixture.holdAck = false;
  assert.equal(await sql(`update ing_run set paused_at=paused_at-interval '15 minutes'
    where run_id='${held.run_id}' and state='PAUSED' and failure_code='ING_HANDOFF_BLOCKED'
    returning 'due'`, false), 'due');
  await waitFor('Automatic probe renews the predecessor handoff', async () =>
    await sql(`select count(*) from handoff_outbox h join run_recovery_session g
      on g.session_id=h.delivery_session_id and g.run_id=h.run_id
      where h.run_id='${held.run_id}' and g.actor_subject='service:ouf-ingestion-recovery'
        and g.reason_code='AUTOMATIC_PROBE' and g.granted_at>=h.next_attempt_at`) === '1');
  const resumed = await record(fourth, 'ACKED', 2);
  verifyAck(resumed, 2, 'Archive');
  assert.equal(resumed.run_id, held.run_id);
  assert.equal(resumed.handoff_id, held.handoff_id);
  assert.equal(resumed.idempotency_key, held.idempotency_key);
  assert.deepEqual(resumed.payload_json, held.payload_json);
  assert.deepEqual(fixture.deliveryBodies.slice(archiveStart), [archiveBody, archiveBody]);
  assert.equal(fixture.acceptedHandoffs.get(held.handoff_id), archiveBody);
  assert.equal(fixture.acceptedHandoffs.size, acceptedBeforeArchive + 1);
  for (const operation of ['status', 'history']) {
    const [row] = await fixture.read(base, operation);
    assert.equal(row.job_ref, held.run_id);
    assert.equal(row.runState, 'COMPLETED');
    assert.equal(row.recoveryAction, 'TERMINAL');
    assert.equal(row.udpHandoffConfirmed, true);
    for (const field of ['retryAt', 'decisionDeadline', 'scheduleDecisionDeadline', 'optionalDecision', 'reviewUrl'])
      assert.equal(Object.hasOwn(row, field), false, operation + ': ' + field);
  }
  console.log('PASS: automatic recovery of the exhausted predecessor handoff with one acceptance and no human deadline.');

  // A candidate legacy handoff must be replayable by the deployed image with exactly the same bytes and key.
  fixture.holdAck = true;
  fixture.reconciledWrite = false;
  fixture.dropLakeReceipt = true;
  const legacy = fixture.publish(7, 'Station', '45.6501234567890123450', undefined, 'source-legacy-retry');
  const legacyPending = await record(legacy, 'FAILED_RETRYABLE', 1);
  const firstLegacyBody = fixture.deliveryBodies.at(-1);
  verifyCandidateValues(legacyPending, firstLegacyBody);
  assert.equal(legacyPending.last_error_code, 'ING_EXECUTION_GATEWAY_503');
  assert.equal(fixture.reconciledWrite, true);
  await docker('stop', '-t', '35', running);
  fixture.holdAck = false;
  await start('old', true, rollbackMigrations);
  const legacyAck = await record(legacy, 'ACKED', 2);
  verifyAck(legacyAck, 2, 'Station');
  assert.deepEqual(legacyAck.payload_json, legacyPending.payload_json);
  assert.equal(legacyAck.idempotency_key, legacyPending.idempotency_key);
  assert.equal(fixture.deliveryBodies.at(-1), firstLegacyBody);
  assert.equal(await sql(`select count(*) from lake_write_evidence where run_id='${legacyAck.run_id}'
    and effect='normalized' and cause_code='ING_LAKE_TRANSPORT_UNCONFIRMED' and receipt_ref is not null`), '1');
  await docker('stop', '-t', '35', running);

  // The predecessor supports ROW acquisition with emission disabled. The saved retry must remain isolated from legacy delivery.
  await start('new', true);
  fixture.holdObjectRead = true;
  const rowRetry = fixture.publish(8, 'Gallery', undefined, rowEvidence, 'source-row-retry');
  const waiting = await waitFor('Candidate durably defers ROW acquisition before staging a handoff', async () =>
    await sql(`select r.run_id from ing_run r join ing_partition p using(run_id)
      where r.publication_id='${rowRetry}' and r.state='RUNNING' and p.retry_code='ING_EXECUTION_GATEWAY_503'
      and not exists(select 1 from handoff_outbox h where h.run_id=r.run_id)
      and not exists(select 1 from lake_write_evidence e where e.run_id=r.run_id)`));
  await docker('stop', '-t', '35', running);

  fixture.holdObjectRead = false;
  const legacyPosts = fixture.deliveries.length;
  const rowPosts = fixture.rowAttempts.length;
  const objectReads = fixture.objectReads;
  await start('old', true, rollbackMigrations);
  const savedRow = await record(rowRetry, 'READY', 0);
  assert.equal(savedRow.run_id, waiting);
  assert.ok(fixture.objectReads > objectReads);
  assert.deepEqual(savedRow.payload_json.propertyProvenance, { version: 1, row: rowEvidence });
  assert.equal(savedRow.delivery_started_at, null);
  const newRow = fixture.publish(9, 'Archive', undefined, rowEvidence, 'source-row-first-seen-on-rollback');
  const stagedByPredecessor = await record(newRow, 'READY', 0);
  assert.deepEqual(stagedByPredecessor.payload_json.propertyProvenance, savedRow.payload_json.propertyProvenance);
  assert.equal(stagedByPredecessor.delivery_started_at, null);
  assert.equal(fixture.deliveries.length, legacyPosts);
  assert.equal(fixture.rowAttempts.length, rowPosts);
  // Both versions count vertical drains. Complete the control CSV before saturating admission.
  const control = fixture.publish(10, 'Theatre', undefined, undefined, verticalReturnCsvSource);
  const controlCsv = await record(control, 'ACKED', 1);
  verifyAck(controlCsv, 1, 'Theatre');
  await docker('stop', '-t', '35', running);

  const gatewayRoot = process.env.OUF_CI_GATEWAY_ROOT;
  assert.ok(gatewayRoot, 'OUF_CI_GATEWAY_ROOT must point to the pinned Gateway checkout');
  await exec('python3', ['scripts/ci/predecessor-gateway.py', gatewayRoot, fixtureDir, String(fixture.port),
    String(gatewayPort), fixture.noticeIssuer, fixture.noticeScope]);
  await docker('run', '-d', '--name', name + '-gateway', '--network', 'host',
    '-v', fixtureDir + '/config.yaml:/usr/local/apisix/conf/config.yaml:ro',
    '-v', fixtureDir + '/apisix.yaml:/usr/local/apisix/conf/apisix.yaml:ro', 'apache/apisix:3.18.0-debian');
  await start('vertical');
  const vertical = fixture.publishVertical();
  // Drive Cantieri's later slots explicitly. Status shows the latest run of the current publication.
  const cantieri = fixture.publishVertical('cantieri', 'PT1H');
  const makeVerticalSlotDue = async publication => {
    assert.equal(await sql(`update ing_schedule set next_run_at=clock_timestamp()
      where publication_id='${publication}' and state='VERTICAL_ACTIVE' and publication_enabled
        and lease_owner is null and isfinite(next_run_at) and next_run_at>clock_timestamp()
      returning 'due'`, false), 'due');
  };
  await waitFor('Both publications are scheduled as disabled before THS confirmation', async () =>
    await sql("select count(*) from ing_schedule where source_id like 'ci-vertical%' and state='DISABLED'") === '2');
  assert.equal(await sql("select count(*) from ing_run where source_id like 'ci-vertical%'"), '0');
  const firstRun = async (sourceId, publicationId) => (await fixture.read(base, 'status', { sourceId, publicationId }))[0];
  assert.equal((await firstRun('ci-vertical', vertical)).reasonCode, 'SOURCE_API_TIME_ZERO_CONFIRMATION_REQUIRED');
  assert.equal((await firstRun('ci-vertical-cantieri', cantieri)).reasonCode, 'SOURCE_API_TIME_ZERO_CONFIRMATION_REQUIRED');
  fixture.confirmVertical();
  fixture.confirmVertical();
  const edicoleRun = await waitFor('One first run confirms Edicole after a repeated receipt', async () =>
    await sql(`select z.run_id from api_time_zero z join ing_run r using(run_id)
       where z.publication_id='${vertical}' and z.completed_at is not null and r.state='SUCCEEDED'`));
  assert.equal(await sql(`select count(*) from ing_run where publication_id='${vertical}'`), '1');
  assert.equal(await sql(`select count(*) from ing_run where publication_id='${cantieri}'`), '0');
  const edicoleStatus = await firstRun('ci-vertical', vertical);
  assert.equal(edicoleStatus.runId, edicoleRun);
  assert.equal(edicoleStatus.reasonCode, 'SOURCE_API_TIME_ZERO_COMPLETE');
  assert.ok(edicoleStatus.confirmedCheckpointRef);
  fixture.confirmVertical('cantieri');
  await waitFor('Cantieri confirms its own first run', async () =>
    (await firstRun('ci-vertical-cantieri', cantieri)).reasonCode === 'SOURCE_API_TIME_ZERO_COMPLETE');
  fixture.verticalDelta();
  await makeVerticalSlotDue(cantieri);
  await waitFor('Cantieri keeps advancing while Edicole freezes before its changed page', async () =>
    (await sql(`select count(*) from api_cursor c join api_schema_notice n using(scope_id)
      where c.source_id='ci-vertical' and c.confirmed_cursor='after-library' and c.block_code='SCHEMA_CHANGED'
        and n.delivered_version=n.version
        and exists(select 1 from api_cursor b where source_id='ci-vertical-cantieri' and confirmed_cursor='after-delta')`)) === '1');
  const [blocked] = await fixture.read(base, 'delta', { sourceId: 'ci-vertical' });
  assert.equal(blocked.reasonCode, 'NEW_PUBLICATION_REQUIRED');
  assert.equal(blocked.blockCode, 'SCHEMA_CHANGED');
  assert.ok(blocked.observedSchemaRef);
  assert.equal(await sql(`select string_agg(e.source_object_id||':'||e.revision||':'||coalesce(e.rev4_outcome,e.outcome),',' order by e.source_object_id,e.revision)
    from api_event e join api_cursor c using(scope_id)
    where c.source_id='ci-vertical-cantieri'`), 'library:1:APPLIED,library:2:APPLIED,new:1:APPLIED,new:2:RETIRED,new:3:REVISION_ADVANCED');
  assert.equal(await sql(`select count(*) from api_event e join api_cursor c using(scope_id)
    where c.source_id='ci-vertical' and e.source_object_id='suspended'`), '0');
  await waitFor('Candidate delivers OPEN and UPDATE with the same owner notice ID', async () => {
    const notices = fixture.schemaNotices.filter(n => n.status === 200 && n.signal.incidentKey === blocked.incidentKey);
    return notices.some(n => n.signal.state === 'OPEN') && notices.some(n => n.signal.state === 'UPDATE')
      && new Set(notices.map(n => n.receipt.noticeId)).size === 1;
  });
  fixture.reviseVertical(blocked);
  await waitFor('The approved revision resumes and closes only on the definitive outcome', async () =>
    (await sql(`select count(*) from api_cursor c join api_schema_notice n using(scope_id)
      where c.source_id='ci-vertical' and c.confirmed_cursor='after-delta' and c.notice_id is null
        and n.incident_key='${blocked.incidentKey}' and n.payload->>'state'='RESOLVED' and n.delivered_version=n.version
        and exists(select 1 from api_page p where p.scope_id=c.scope_id and p.page_no=n.target_page
          and p.from_cursor='after-library' and p.confirmed_at is not null)`)) === '1');
  assert.equal(await sql(`select count(*) from api_event e join api_cursor c using(scope_id)
    where c.source_id='ci-vertical' and e.source_object_id='suspended' and e.outcome='APPLIED'`), '1');
  assert.equal((await firstRun('ci-vertical', vertical)).runId, edicoleRun);
  const lifecycle = fixture.schemaNotices.filter(n => n.status === 200 && n.signal.incidentKey === blocked.incidentKey);
  assert.deepEqual(new Set(lifecycle.map(n => n.signal.state)), new Set(['OPEN', 'UPDATE', 'RESOLVED']));
  assert.equal(new Set(lifecycle.map(n => n.receipt.noticeId)).size, 1);
  assert.equal(lifecycle.at(-1).signal.reason, 'REVISION_ACTIVATED');
  assert.equal(await sql(`select owner_notice_id from api_schema_notice where incident_key='${blocked.incidentKey}'`),
    lifecycle[0].receipt.noticeId);
  // Discover the separate slot before injecting the return faults, but admit its
  // first run only once Cantieri is draining. Keep the following slot in the future.
  const dueVertical = fixture.publishVertical('slot', 'PT1H');
  await waitFor('The separate publication is discovered before its confirmation', async () =>
    await sql(`select count(*) from ing_schedule where publication_id='${dueVertical}'
      and state='DISABLED' and not publication_enabled`) === '1');
  assert.equal(await sql(`select count(*) from ing_run where publication_id='${dueVertical}'`), '0');

  const pendingVertical = fixture.publishVertical('pending');
  fixture.holdSchemaNotice = true;
  fixture.changeEdicoleSchemaBeforeReturn();
  fixture.holdVerticalAck = true;
  fixture.cantieriSchemaChanged = true;
  fixture.appendCantieriReturnDelta();
  await makeVerticalSlotDue(cantieri);
  const retryingNotice = await waitFor('Candidate persists a retryable notice while both confirmed collections stay active', async () => {
    const failed = fixture.schemaNotices.find(n => n.status === 503 && n.signal.state === 'OPEN'
      && n.signal.incidentKey.includes(':ci-vertical:'));
    if (!failed) return false;
    const { incidentKey } = failed.signal;
    return await sql(`select count(*) from api_schema_notice n join api_cursor c on c.notice_id=n.notice_id
      where n.incident_key='${incidentKey}' and n.delivered_version=0 and n.attempts>0 and not n.stopped
        and c.block_code='SCHEMA_CHANGED' and c.confirmed_cursor='after-delta'
        and (select count(*) from ing_schedule where source_id in ('ci-vertical','ci-vertical-cantieri')
             and state='VERTICAL_ACTIVE' and publication_enabled)=2
        and exists(select 1 from ing_schedule where publication_id='${pendingVertical}' and state='DISABLED')`) === '1' && failed;
  });
  const pendingDelivery = await waitFor('UDP declines the new Cantieri handoff', () =>
    fixture.verticalReturnAttempts.find(attempt => attempt.status === 503));
  const cantieriDelivery = async () => JSON.parse(await sql(`select row_to_json(saved) from (
    select d.owner_run, d.attempts, d.started_at, d.retry_at, d.receipt_ref, d.lease_id, d.stop_code,
           r.state as run_state, p.state as partition_state
    from api_delivery d join ing_run r on r.run_id=d.owner_run join ing_partition p on p.run_id=r.run_id
    where d.handoff_id='${pendingDelivery.handoffId}') saved`));
  const drainingRun = await waitFor('Cantieri is VERTICAL_DRAINING with a persisted delivery retry', async () => {
    const saved = await cantieriDelivery();
    return saved.run_state === 'VERTICAL_DRAINING' && saved.partition_state === 'DRAINING'
      && saved.attempts > 0 && saved.receipt_ref === null && saved.lease_id === null && saved.stop_code === null
      && Date.parse(saved.retry_at) - Date.parse(saved.started_at) >= 15000
      && saved.owner_run;
  });
  const drainingHistory = (await fixture.read(base, 'history', { sourceId: 'ci-vertical-cantieri' }))
    .find(row => row.job_ref === drainingRun);
  assert.equal(drainingHistory?.run_state, 'DRAINING');
  assert.equal(drainingHistory?.runState, 'DRAINING');

  fixture.confirmVertical('slot');
  await waitFor('A separate publication completes its confirmed first run while Cantieri drains', async () =>
    await sql(`select z.run_id from api_time_zero z join ing_run r using(run_id)
      where z.publication_id='${dueVertical}' and z.receipt_id is not null and z.completed_at is not null and r.state='SUCCEEDED'`));
  await docker('stop', '-t', '35', running);
  const savedDelivery = await cantieriDelivery();
  assert.equal(savedDelivery.run_state, 'VERTICAL_DRAINING');
  assert.equal(savedDelivery.partition_state, 'DRAINING');
  assert.equal(savedDelivery.receipt_ref, null);
  const guardedCompletions = await sql(`begin;
    with completed as (update ing_partition set state='SUCCEEDED' where run_id='${savedDelivery.owner_run}' returning 1)
    select count(*) from completed;
    with completed as (update ing_run set state='SUCCEEDED' where run_id='${savedDelivery.owner_run}' returning 1)
    select count(*) from completed;
    rollback`, false);
  assert.deepEqual(guardedCompletions.split(/\r?\n/), ['0', '0'], 'V30 must protect both the partition and the run without a receipt');
  // Set a due time with the candidate stopped. Both images still have to honor the saved slot.
  await makeVerticalSlotDue(dueVertical);
  const dueSlot = async () => JSON.parse(await sql(`select row_to_json(slot) from (
    select next_run_at, last_dispatched_at, lease_owner, lease_until, state, publication_enabled
    from ing_schedule where publication_id='${dueVertical}') slot`));
  const savedSlot = await dueSlot();
  assert.equal(savedSlot.state, 'VERTICAL_ACTIVE');
  assert.equal(savedSlot.publication_enabled, true);
  assert.equal(savedSlot.lease_owner, null);
  assert.equal(await sql(`select count(*) from ing_run where publication_id='${dueVertical}'`), '1');
  const admission = async () => JSON.parse(await sql(`select row_to_json(capacity) from (
    select global_running_limit, state as pressure, count(distinct source_id) as active
    from runtime_pressure_policy cross join (
      select source_id from ing_run where state in ('READY','PREFLIGHT','RUNNING','DRAINING','VERTICAL_DRAINING')
      union all select source_id from ing_schedule where lease_until>transaction_timestamp()
    ) admitted where policy_key='GLOBAL' group by global_running_limit, state
  ) capacity`));
  const { global_running_limit: originalLimit, active: saturatedLimit } = await admission();
  await sql(`update runtime_pressure_policy set global_running_limit=${saturatedLimit} where policy_key='GLOBAL'`, false);
  const beforeReturn = await verticalEvidence();
  for (const [table, rows] of Object.entries(beforeReturn)) assert.ok(rows.length, table + ' has no candidate writes');
  const priorNotices = fixture.schemaNotices.length;
  const priorFetches = fixture.verticalFetches;
  const priorVerticalPosts = fixture.verticalReturnAttempts.length;
  fixture.holdSchemaNotice = false;
  const beforePredecessorDiscovery = await sql("select clock_timestamp()");
  await start('old', true, rollbackMigrations);
  assert.deepEqual(await history('new'), upgradedHistory);
  await waitFor('Predecessor rediscovers the upstream publication without admitting it', async () =>
    await sql(`select count(*) from ing_schedule where publication_id='${pendingVertical}' and state='DISABLED'
      and not publication_enabled and discovery_verified_at>'${beforePredecessorDiscovery}'::timestamptz`) === '1');
  await waitFor('Predecessor rediscovers the due confirmed vertical slot', async () =>
    await sql(`select count(*) from ing_schedule where publication_id='${dueVertical}'
      and '${savedSlot.next_run_at}'::timestamptz<=clock_timestamp()
      and discovery_verified_at>'${beforePredecessorDiscovery}'::timestamptz`) === '1');
  const capacity = await admission();
  assert.equal(capacity.pressure, 'NORMAL');
  assert.equal(capacity.global_running_limit, saturatedLimit);
  assert.ok(capacity.active >= saturatedLimit, 'draining vertical sources must saturate the shared limit');
  for (const operation of ['status', 'history']) {
    const items = await fixture.readMixed(base, operation);
    const draining = items.find(row => row.source_ref === 'ci-vertical-cantieri' && row.job_ref === drainingRun);
    const csv = items.find(row => row.source_ref === verticalReturnCsvSource && row.job_ref === controlCsv.run_id);
    assert.equal(draining?.run_state, 'DRAINING', operation + ': Cantieri persisted drain projection');
    assert.equal(draining.runState, 'DRAINING', operation + ': Cantieri operational drain projection');
    assert.equal(csv?.run_state, 'SUCCEEDED', operation + ': independent CSV completion');
    assert.equal(csv.udpHandoffConfirmed, true, operation + ': independent CSV receipt');
  }
  await docker('stop', '-t', '35', running);
  // V41 discovers both schedules. THS still gates the first and saturated admission
  // gates the second. The old container has no vertical poll, delivery or notice worker.
  assert.equal(await sql(`select count(*) from ing_run where publication_id='${pendingVertical}'`), '0');
  assert.equal(await sql(`select count(*) from ing_run where publication_id='${dueVertical}'`), '1',
    'Predecessor created a run for the due vertical slot');
  assert.deepEqual(await dueSlot(), savedSlot, 'Predecessor changed the confirmed slot');
  assert.deepEqual(await cantieriDelivery(), savedDelivery, 'Predecessor changed the draining run or delivery');
  assert.equal(fixture.schemaNotices.length, priorNotices);
  assert.equal(fixture.verticalFetches, priorFetches);
  assert.equal(fixture.verticalReturnAttempts.length, priorVerticalPosts);
  assert.deepEqual(await verticalEvidence(), beforeReturn, 'Predecessor changed saved vertical state');

  fixture.holdVerticalAck = false;
  fixture.cantieriSchemaChanged = false;
  await start('vertical', true);
  await waitFor('Candidate consumes the same due slot once and completes the new run', async () =>
    await sql(`select count(*) from ing_run where publication_id='${dueVertical}'
      and schedule_due_at='${savedSlot.next_run_at}'::timestamptz and state='SUCCEEDED'`) === '1');
  const resumedDelivery = await waitFor('Candidate acknowledges the saved delivery and completes its original run', async () => {
    const saved = await cantieriDelivery();
    return saved.receipt_ref === 'udp://handoffs/' + pendingDelivery.handoffId
      && saved.run_state === 'SUCCEEDED' && saved.partition_state === 'SUCCEEDED' && saved;
  });
  assert.equal(resumedDelivery.owner_run, savedDelivery.owner_run);
  assert.equal(resumedDelivery.started_at, savedDelivery.started_at);
  assert.ok(resumedDelivery.attempts > savedDelivery.attempts);
  // Now let a fresh Cantieri run reconcile the accepted outcome and confirm the page.
  await makeVerticalSlotDue(cantieri);
  const returnedNotice = await waitFor('Candidate resumes the saved notice and the independent collection advances', async () => {
    const incident = retryingNotice.signal.incidentKey;
    const delivered = fixture.schemaNotices.find(n => n.status === 200 && n.signal.incidentKey === incident);
    if (!delivered) return false;
    return await sql(`select count(*) from api_schema_notice n join api_cursor c on c.notice_id=n.notice_id
      where n.incident_key='${incident}' and n.delivered_version=n.version and not n.stopped
        and n.owner_notice_id='${delivered.receipt.noticeId}'
        and c.block_code='SCHEMA_CHANGED' and c.confirmed_cursor='after-delta'
        and exists(select 1 from api_cursor b join api_occurrence o using(scope_id)
          join api_event e on e.handoff_id=o.original_handoff and e.scope_id=o.scope_id
          join api_page p on p.scope_id=o.scope_id and p.page_no=o.page_no
          where b.source_id='ci-vertical-cantieri' and p.from_cursor='after-delta' and p.next_cursor='after-return'
            and not p.cancelled and p.confirmed_at is not null and not o.rejected
            and e.handoff_id='${pendingDelivery.handoffId}' and e.source_object_id='return' and e.outcome='APPLIED')`) === '1' && delivered;
  });
  assert.deepEqual(returnedNotice.signal, retryingNotice.signal, 'the saved opening changed on retry');
  assert.deepEqual(Object.keys(returnedNotice.receipt), ['noticeId']);
  assert.equal(await sql(`select e.outcome,e.rev4_outcome from api_event e join api_cursor c using(scope_id)
    where c.source_id='ci-vertical-cantieri' and e.source_object_id='new' and e.revision=3`),
  'RETIRED|REVISION_ADVANCED', 'Cantieri must retain a single revision advance');
  // Both reads from after-delta include the tombstone. Schema recovery cancels the first page and confirms its replay.
  const tombstoneOccurrences = await sql(`select p.from_cursor,p.cancelled,p.confirmed_at is not null,o.rejected
    from api_event e join api_cursor c using(scope_id)
    join api_occurrence o on o.scope_id=e.scope_id and o.original_handoff=e.handoff_id
    join api_page p on p.scope_id=o.scope_id and p.page_no=o.page_no
    where c.source_id='ci-vertical-cantieri' and e.source_object_id='new' and e.revision=3
      and p.next_cursor='after-return' order by p.page_no,o.item_index`);
  assert.deepEqual(tombstoneOccurrences.split(/\r?\n/), ['after-delta|t|f|f', 'after-delta|f|t|f'],
    'the tombstone must have one cancelled occurrence and one confirmed replay');

  await docker('stop', '-t', '35', running);
  // Check again after reconciliation so a duplicate during replay cannot go unnoticed.
  assert.equal(await sql(`select count(*) from ing_run where publication_id='${dueVertical}'
    and schedule_due_at='${savedSlot.next_run_at}'::timestamptz`), '1', 'duplicate run for the saved slot');
  for (const attempt of fixture.verticalReturnAttempts) {
    assert.equal(attempt.handoffId, pendingDelivery.handoffId);
    assert.equal(attempt.bodyText, pendingDelivery.bodyText, 'Cantieri retry changed its bytes');
  }
  assert.equal(fixture.verticalReturnAttempts.filter(attempt => attempt.status === 201).length, 1,
    'Cantieri must have exactly one accepted delivery across retries and replay');
  await sql(`update runtime_pressure_policy set global_running_limit=${originalLimit} where policy_key='GLOBAL'`, false);
  console.log(`PASS: the predecessor preserved vertical state and read mixed pages at the global limit, and V${newVersions.at(-1)} resumed the saved handoff.`);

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
  await start('vertical', true, 1);
  assert.deepEqual(await history('new', [probe]), nextHistory, 'history changed after candidate restart');
  console.log('PASS: candidate ready after next-release migration (FUTURE_MIGRATIONS_PRESENT, 1).');
} catch (error) {
  if (running) await reportReadinessFailure();
  // Keep failure evidence to schema versions, states and owner error codes.
  for (const query of [
    'select version, success from flyway_schema_history where version is not null order by installed_rank desc limit 1',
    'select state, failure_code from ing_run order by created_at limit 10',
    `select r.source_id, h.state, h.attempts, h.last_error_code, h.delivery_stop_reason
      from handoff_outbox h join ing_run r using(run_id) order by h.created_at limit 10`,
    `select s.source_id, s.state, s.publication_enabled, s.lease_owner is not null as leased,
        s.next_run_at<=clock_timestamp() as due, z.receipt_id is not null as confirmed, z.completed_at is not null as completed,
        r.state as run_state, r.failure_code, c.block_code
      from ing_schedule s left join api_time_zero z using(tenant_id,source_id,publication_id)
      left join ing_run r on r.run_id=z.run_id
      left join api_cursor c on c.tenant_id=s.tenant_id and c.source_id=s.source_id
      where s.source_id='ci-vertical-slot'`,
    `select r.state, p.state, s.snapshot_json->>'acquisitionMode' as snapshot_mode,
       s.snapshot_json#>>'{configuration,publishedBundle,extractionProfile,runtime,execution,acquisitionMode}' as execution_mode,
       d.attempts, d.retry_at, d.lease_id is not null as leased, d.stop_code, d.receipt_ref is not null as received
     from api_delivery d join ing_run r on r.run_id=d.owner_run join ing_partition p on p.run_id=r.run_id
     join runtime_configuration_snapshot s on s.run_id=r.run_id
     where r.source_id='ci-vertical-cantieri' order by d.sequence_no desc limit 5`,
  ]) {
    const facts = await sql(query).catch(() => 'unavailable');
    console.error(query + '\n' + facts);
  }
  throw error;
} finally {
  fixture.close();
}
