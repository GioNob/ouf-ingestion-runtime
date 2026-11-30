import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { setTimeout as sleep } from 'node:timers/promises';
import { promisify } from 'node:util';
import { concept, conceptProperty, coordinates, geometryProperty, latitudeProperty, property, source, startFixture } from './predecessor-fixture.mjs';

const exec = promisify(execFile);
const [scratch, name] = process.argv.slice(2);
const base = 'http://127.0.0.1:18133';
const gatewayPort = 18134;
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
  const image = await read((role === 'next' ? 'new' : role) + '.id');
  if (restart) {
    await docker('start', running);
  } else {
    const { PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD } = process.env;
    await docker('run', '-d', '--name', running, '--network', 'host', '-v', fixtureDir + ':/fixture:ro',
      '-e', `OUF_ING_DB_URL=jdbc:postgresql://${PGHOST}:${PGPORT}/${PGDATABASE}`,
      '-e', 'OUF_ING_DB_USER=' + PGUSER, '-e', 'OUF_ING_DB_PASSWORD=' + PGPASSWORD, image,
      '--server.address=127.0.0.1', '--server.port=18133', '--spring.flyway.enabled=true',
      '--spring.flyway.ignore-migration-patterns=*:future',
      ...(role === 'next' ? ['--spring.flyway.locations=classpath:db/migration,filesystem:/fixture/next-migration'] : []),
      '--ouf.ingestion.vertical.enabled=true', '--ouf.ingestion.vertical.schema-change-enabled=true',
      '--ouf.ingestion.activation.gateway-url=http://127.0.0.1:' + gatewayPort, ...fixture.args);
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
    if (role === 'new') {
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

async function record(publication, expected) {
  // The only interpolated SQL value is the publication UUID generated in the fixture.
  const query = `select row_to_json(record) from (
    select r.run_id, r.state as run_state, p.state as partition_state, h.handoff_id,
           h.idempotency_key, h.payload_json, h.attempts, h.state, h.last_error_code,
           h.downstream_receipt_ref, w.committed_handoff_id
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
  const gatewayRoot = process.env.OUF_CI_GATEWAY_ROOT;
  assert.ok(gatewayRoot, 'OUF_CI_GATEWAY_ROOT must point to the pinned Gateway checkout');
  await exec('python3', ['scripts/ci/predecessor-gateway.py', gatewayRoot, fixtureDir, String(fixture.port),
    String(gatewayPort), fixture.noticeIssuer, fixture.noticeScope]);
  await docker('run', '-d', '--name', name + '-gateway', '--network', 'host',
    '-v', fixtureDir + '/config.yaml:/usr/local/apisix/conf/config.yaml:ro',
    '-v', fixtureDir + '/apisix.yaml:/usr/local/apisix/conf/apisix.yaml:ro', 'apache/apisix:3.18.0-debian');
  await start('old');
  const oldHistory = await history('old');
  const first = fixture.publish(1, 'Library');
  const baseline = await record(first, 'ACKED');
  verifyAck(baseline, 1, 'Library');
  await docker('stop', '-t', '35', running);

  await start('new');
  const upgradedHistory = await history('new');
  assert.deepEqual(upgradedHistory.slice(0, oldHistory.length), oldHistory, 'candidate changed the V27 prefix');
  assert.deepEqual(upgradedHistory.slice(oldHistory.length).map(row => row.version), ['28']);
  assert.equal(oldHistory.at(-1).version, '27');
  await verifyRead('status', [[first, baseline]], true);
  await verifyRead('history', [[first, baseline]], true);
  fixture.holdAck = true;
  fixture.dropLakeReceipt = true;
  const second = fixture.publish(2, 'Station', '45.6501234567890123450');
  const pending = await record(second, 'FAILED_RETRYABLE');
  verifyCandidateValues(pending, fixture.deliveryBodies[1]);
  const raw = fixture.rawObjects.get(pending.payload_json.rawObjectRef);
  assert.equal(raw?.placeTypeCode, 'ST');
  assert.equal(raw?.geometry, `POINT (${coordinates.join(' ')})`);
  assert.equal(pending.last_error_code, 'ING_EXECUTION_GATEWAY_503');
  assert.equal(pending.attempts, 1);
  assert.equal(fixture.reconciledWrite, true);
  assert.ok(fixture.referenceBatches >= 2, 'candidate must verify pins before processing and on retry');
  assert.equal(pending.committed_handoff_id, baseline.handoff_id, 'watermark advanced without ACK');
  assert.ok(pending.idempotency_key);
  const [recovering] = await fixture.read(base, 'status');
  assert.equal(recovering.job_ref, pending.run_id);
  assert.equal(recovering.recoveryAction, 'AUTOMATIC_RETRY');
  assert.ok(Number.isFinite(Date.parse(recovering.retryAt)));
  assert.equal(recovering.udpHandoffConfirmed, false);
  await docker('stop', '-t', '35', running);
  assert.deepEqual(fixture.deliveries, [baseline.payload_json, pending.payload_json]);

  fixture.holdAck = false;
  await start('old', true);
  assert.deepEqual(await history('new'), upgradedHistory, 'Flyway history changed on return');
  const retried = await record(second, 'ACKED');
  // APISIX returns 502 when the Lake fixture closes the upstream connection before sending the receipt.
  assert.equal(await sql(`select count(*) from lake_write_evidence where run_id='${retried.run_id}'
    and effect='normalized' and cause_code='ING_EXECUTION_GATEWAY_502' and receipt_ref is not null`), '1');
  verifyAck(retried, 2, 'Station');
  verifyCandidateValues(retried, fixture.deliveryBodies[2]);
  assert.equal(fixture.deliveryBodies[2], fixture.deliveryBodies[1], 'HTTP handoff changed on predecessor redelivery');
  assert.deepEqual(retried.payload_json, pending.payload_json);
  assert.equal(retried.idempotency_key, pending.idempotency_key);
  await verifyRead('status', [[second, retried]]);
  await verifyRead('history', [[second, retried], [first, baseline]]);

  const third = fixture.publish(3, 'Museum');
  const afterReturn = await record(third, 'ACKED');
  verifyAck(afterReturn, 1, 'Museum');
  await verifyRead('history', [[third, afterReturn], [second, retried], [first, baseline]]);
  assert.deepEqual(fixture.deliveries, [baseline.payload_json, pending.payload_json, pending.payload_json, afterReturn.payload_json]);
  assert.equal(await sql(`select (select count(*) from ing_run), (select count(*) from ing_partition),
                                (select count(*) from handoff_outbox)`), '3|3|3');
  console.log('PASS: three managed runs, predecessor reads, same candidate handoff retried and acknowledged.');

  fixture.holdAck = true;
  const fourth = fixture.publish(4, 'Archive');
  const held = await record(fourth, 'FAILED_RETRYABLE');
  assert.match(held.run_id, /^[0-9a-f-]{36}$/);
  // Advance only the CI fixture's existing timer. The predecessor must detect exhaustion and write the pause itself.
  await sql(`update handoff_outbox set delivery_started_at=clock_timestamp()-interval '25 hours'
    where run_id='${held.run_id}' and state='FAILED_RETRYABLE'`, false);
  const expectedDeadlineMs = await waitFor('Predecessor pauses an exhausted handoff on V27', async () => {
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
  console.log('PASS: predecessor pause on V27 has a stable decision deadline in status and history.');

  const vertical = fixture.publishVertical();
  const cantieri = fixture.publishVertical('cantieri');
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
  const pendingVertical = fixture.publishVertical('pending');
  fixture.holdSchemaNotice = true;
  fixture.changeEdicoleSchemaBeforeReturn();
  const retryingNotice = await waitFor('Candidate persists a retryable notice while both confirmed collections stay active', async () => {
    const failed = fixture.schemaNotices.find(n => n.status === 503 && n.signal.state === 'OPEN');
    if (!failed) return false;
    const { incidentKey } = failed.signal;
    return await sql(`select count(*) from api_schema_notice n join api_cursor c on c.notice_id=n.notice_id
      where n.incident_key='${incidentKey}' and n.delivered_version=0 and n.attempts>0 and not n.stopped
        and c.block_code='SCHEMA_CHANGED' and c.confirmed_cursor='after-delta'
        and (select count(*) from ing_schedule where source_id in ('ci-vertical','ci-vertical-cantieri')
             and state='ACTIVE' and publication_enabled)=2
        and exists(select 1 from ing_schedule where publication_id='${pendingVertical}' and state='DISABLED')`) === '1' && failed;
  });
  await docker('stop', '-t', '35', running);
  const evidence = {
    api_page: 'confirmed_at is not null', api_event: 'outcome is not null', api_delivery: 'receipt_ref is not null',
    api_occurrence: 'true', api_schema_notice: "payload->>'state'='RESOLVED' and delivered_version=version", api_time_zero: 'true',
  };
  function evidenceRows(table, condition) {
    return sql(`select coalesce(jsonb_agg(to_jsonb(t) order by to_jsonb(t)), '[]') from ${table} t where ${condition}`);
  }
  const beforeReturn = new Map();
  for (const [table, condition] of Object.entries(evidence)) {
    const rows = JSON.parse(await evidenceRows(table, condition));
    assert.ok(rows.length, table + ' must have candidate writes');
    beforeReturn.set(table, rows.map(row => JSON.stringify(row)));
  }
  fixture.holdSchemaNotice = false;
  const beforePredecessorDiscovery = await sql("select clock_timestamp()");
  await start('old', true);
  assert.deepEqual(await history('new'), upgradedHistory);
  await waitFor('Predecessor rediscovers the enabled upstream publication without admitting it', async () =>
    await sql(`select count(*) from ing_schedule where publication_id='${pendingVertical}' and state='DISABLED'
      and discovery_verified_at>'${beforePredecessorDiscovery}'::timestamptz`) === '1');
  assert.equal(await sql(`select count(*) from ing_run where publication_id='${pendingVertical}'`), '0');
  fixture.appendCantieriDeltaAfterReturn();
  const returnedNotice = await waitFor('V27 rejects the shared 200 receipt while the independent collection progresses', async () => {
    const incident = retryingNotice.signal.incidentKey;
    const delivered = fixture.schemaNotices.find(n => n.status === 200 && n.signal.incidentKey === incident);
    if (!delivered) return false;
    return await sql(`select count(*) from api_schema_notice n join api_cursor c on c.notice_id=n.notice_id
      where n.incident_key='${incident}' and n.delivered_version=0 and n.stopped
        and c.block_code='SCHEMA_CHANGED' and c.confirmed_cursor='after-delta'
        and exists(select 1 from api_cursor b join api_event e using(scope_id)
          where b.source_id='ci-vertical-cantieri' and b.confirmed_cursor='after-return'
            and e.source_object_id='return' and e.outcome='APPLIED')`) === '1' && delivered;
  });
  assert.deepEqual(returnedNotice.signal, retryingNotice.signal, 'predecessor changed the pending opening');
  assert.deepEqual(Object.keys(returnedNotice.receipt), ['noticeId']);
  assert.equal(await sql(`select count(*) from api_event e join api_cursor c using(scope_id)
    join api_occurrence o on o.original_handoff=e.handoff_id
    join api_page p on p.scope_id=o.scope_id and p.page_no=o.page_no
    where c.source_id='ci-vertical-cantieri' and e.source_object_id='new' and e.revision=3
      and e.outcome='RETIRED' and e.rev4_outcome='REVISION_ADVANCED' and p.next_cursor='after-return'`), '1');

  for (const [table, condition] of Object.entries(evidence)) {
    const after = new Set(JSON.parse(await evidenceRows(table, condition)).map(row => JSON.stringify(row)));
    for (const row of beforeReturn.get(table)) assert.ok(after.has(row), 'predecessor changed retained ' + table + ' evidence');
  }
  await docker('stop', '-t', '35', running);
  console.log('D-080: V27 cannot deliver notices with V4 enabled. V4 remains disabled by default.');

  const nextVersion = upgradedHistory.at(-1).version + '.1';
  assert.match(nextVersion, /^\d+(?:\.\d+)+$/);
  const probe = 'V' + nextVersion + '__ci_predecessor_return_probe.sql';
  await mkdir(fixtureDir + '/next-migration');
  await writeFile(fixtureDir + '/next-migration/' + probe,
    'CREATE TABLE ouf_ingestion.ci_predecessor_return_probe (id integer PRIMARY KEY);\n');
  await start('next');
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
