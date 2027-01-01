// Local peers for the managed CSV scenario in ManagedRepeatabilityRuntimeTest.
import assert from 'node:assert/strict';
import { createHash, createHmac, generateKeyPairSync, randomBytes, randomUUID, sign } from 'node:crypto';
import { mkdir, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';

export const source = 'source-a';
export const verticalReturnCsvSource = 'source-vertical-return-control';
export const property = 'https://example.test/name';
export const latitudeProperty = 'https://example.test/latitude';
export const geometryProperty = 'https://example.test/geometry';
export const conceptProperty = 'https://example.test/place-type';
export const coordinates = ['13.77012345678901234567', '45.65012345678901234567'];
export const concept = 'https://example.test/concept/station';
export const rowEvidence = {
  sourceUrl: { value: 'https://example.test/fonti/stazione', sourceField: 'fonte_struttura' },
  consultedOn: { value: '2026-11-26', sourceField: 'data_consultazione' },
};
const rowPath = '/rc3/row/v1/handoff';
const tenant = 'tenant-a';
const scope = 'ingestion.operations.read';
const semantic = { semanticId: 'core', semanticVersion: '1', revisionId: randomUUID(), publicationSetId: randomUUID() };
const digest = bytes => createHash('sha256').update(bytes).digest('hex');
const issuer = 'https://auth.test/realms/ouf';
const noticeScope = 'ouf.source.api.schema-notice.report';
const sorted = (_, v) => v && typeof v === 'object' && !Array.isArray(v)
  ? Object.fromEntries(Object.keys(v).sort().map(k => [k, v[k]])) : v;
const verticalFields = ['id', 'name'].map(name => ({ name, type: 'string', nullable: false, description: name }));
const changedFields = [...verticalFields, { name: 'zone', type: 'string', nullable: true, description: 'Zone' }];
const fieldsDigest = fields => digest(JSON.stringify(fields, sorted));
const targetVocabulary = 'https://example.test/vocabulary/place-type@' + randomUUID();
const definition = { targetVocabulary, entries: [{ code: 'ST', concept }] };
const map = {
  semanticId: 'https://example.test/value-map/place-type', semanticVersion: '1',
  revisionId: randomUUID(), publicationSetId: semantic.publicationSetId,
  targetVocabulary, definition, definitionSha256: digest(JSON.stringify(definition, sorted)),
};
map.valueMapRef = map.semanticId + '@' + map.publicationSetId;

function publication(sequence, value, latitude, row, sourceId) {
  const columns = ['id', 'name'];
  const cells = [sequence, value];
  const mappings = [{ sourceField: 'name', targetPropertyIri: property, transform: 'IDENTITY' }];
  const bindings = [semantic];
  if (latitude !== undefined) {
    columns.push('latitude', 'geometry', 'placeTypeCode');
    cells.push(latitude, `POINT (${coordinates.join(' ')})`, 'ST');
    mappings.push({ sourceField: 'latitude', targetPropertyIri: latitudeProperty, transform: 'DECIMAL_DOT_V1' });
    mappings.push({ sourceField: 'geometry', targetPropertyIri: geometryProperty, transform: 'WKT_V1',
      transformParams: { crs: 'EPSG:4326' } });
    mappings.push({ sourceField: 'placeTypeCode', targetPropertyIri: conceptProperty, transform: 'VALUE_MAP_V1',
      transformParams: { valueMapRef: map.valueMapRef } });
    bindings.push(map);
  }
  if (row) {
    columns.push(row.sourceUrl.sourceField, row.consultedOn.sourceField);
    cells.push(row.sourceUrl.value, row.consultedOn.value);
  }
  const csv = Buffer.from(`${columns.join(';')}\n${cells.join(';')}\n`);
  const ref = `object://files/approved-${sequence}.csv`;
  const execution = {
    acquisitionMode: 'INTERNAL_MANAGED_CSV', adapterId: 'managed-tabular-v1', adapterRuntimeVersion: '1.0.0',
    sourceSchemaRef: 'schema:1', sourceSchemaId: 'places', sourceSchemaVersion: '1',
    semanticPublicationSetRef: 'semantic:1', adapterProfileRef: 'adapter:1', observationPolicy: 'ACQUISITION_TIME',
    expectedSize: csv.length, maxRows: 100, maxColumns: 20, maxCellChars: 1000,
  };
  const bundle = {
    bundleId: 'bundle-' + sourceId, bundleVersion: String(sequence), status: 'ACTIVE',
    source: { sourceId, sourceKind: 'INTERNAL_MANAGED', acquisitionMode: 'MANAGED' },
    createdFromOnboardingVersion: randomUUID(), syncProfile: {},
    semanticRefs: bindings.map(pin => pin.semanticId + '@' + pin.semanticVersion), semanticReferenceBindings: bindings,
    extractionProfile: { runtime: { execution, stagingRef: ref, contentHash: 'sha256:' + digest(csv), csvDelimiter: ';' },
      projection: { PLACE: columns } },
    semanticMapping: { sourceType: { sourceId, typeCode: 'PLACE' },
      propertyMappings: mappings },
    sourceObjectIdentityPolicy: { strategy: 'NATIVE_KEY', sourceFields: ['id'] },
    changeRepresentationProfile: { mode: 'FULL_SNAPSHOT' },
    dataAccessPolicies: mappings.map(m => ({ target: m.targetPropertyIri, label: 'OPEN', scope: 'PROPERTY' })),
  };
  if (row) bundle.provenanceMappings = [
    { sourceField: row.sourceUrl.sourceField, type: 'SOURCE_URL', target: 'ROW' },
    { sourceField: row.consultedOn.sourceField, type: 'CONSULTED_ON', target: 'ROW' },
  ];
  // PublishedActivation hashes sorted map keys, preserving array order.
  bundle.checksum = 'sha256:' + digest(JSON.stringify(bundle, sorted));
  return { csv, ref, envelope: { publicationId: randomUUID(), publicationSequence: sequence, tenantId: tenant,
    sourceId, sourceStatus: 'ENABLED', onboardingVersionId: bundle.createdFromOnboardingVersion,
    checksum: bundle.checksum, bundle } };
}

export async function startFixture(dir) {
  const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 2048 });
  const jwk = { ...publicKey.export({ format: 'jwk' }), kid: 'fixture', alg: 'RS256', use: 'sig' };
  const noticeScopes = [noticeScope, ...['ci-vertical', 'ci-vertical-cantieri'].map(s => noticeScope + ':' + tenant + ':' + s)];
  let token;
  const key = randomBytes(32).toString('hex');
  // Keep the ordinary reader source-scoped. V41 also checks the collection without
  // a sourceRef for unfiltered pages, even if every individual row is visible.
  const readableSources = [source, 'source-row-invalid', 'source-legacy-during-return', 'source-legacy-retry',
    'source-row-retry', 'source-row-first-seen-on-rollback', verticalReturnCsvSource,
    'ci-vertical', 'ci-vertical-cantieri', 'ci-vertical-pending', 'ci-vertical-slot'];
  const collectionReader = 'collection-reader';
  const readGrant = (subjectId, resourceAttributes) => ({
    grantId: 'grant:read:' + (resourceAttributes.sourceRef ?? collectionReader),
    capabilityId: scope, subjectId, tenantId: tenant,
    validFrom: new Date(Date.now() - 60000).toISOString(), validUntil: new Date(Date.now() + 3600000).toISOString(),
    constraints: { resourceType: 'operational', resourceAttributes, allowedDetailLevels: ['TENANT_OPERATIONAL'] },
  });
  const policy = JSON.stringify({
    bundleId: 'fixture', version: 1, publishedAt: new Date().toISOString(),
    capabilities: [{ capabilityId: scope, operation: 'EXECUTE', requiredScope: scope, allowedActors: ['HUMAN'] }],
    grants: [
      ...readableSources.map(sourceRef => readGrant('reader', { sourceRef })),
      readGrant(collectionReader, { module: 'INGESTION' }),
    ],
  });
  await mkdir(dir);
  for (const [file, data] of Object.entries({ key, policy })) {
    await writeFile(`${dir}/${file}`, data, { mode: 0o444 });
  }
  let current;
  const vertical = new Map();
  const apiHandoffs = new Map();
  const cursorTokens = ['after-library', 'after-delta', 'after-return', 'after-probe'];
  const noticeIds = new Map();
  function activeVertical(collection) {
    const lane = vertical.get(collection);
    assert.ok(lane);
    return lane;
  }
  const fixture = {
    referenceBatches: 0, deliveries: [], deliveryBodies: [], rawObjects: new Map(), holdAck: false, dropLakeReceipt: false, droppedWrite: null, reconciledWrite: false,
    holdSchemaNotice: false, schemaNotices: [], verticalFetches: 0,
    holdVerticalAck: false, cantieriSchemaChanged: false, verticalReturnAttempts: [],
    normalizedObjects: new Map(), acceptedHandoffs: new Map(), holdObjectRead: false, objectReads: 0,
    rowRoute: 'compatible', rowAttempts: [], dropRowReceipt: false,
    publish(sequence, value, latitude, row, sourceId = source) {
      current = publication(sequence, value, latitude, row, sourceId);
      return current.envelope.publicationId;
    },
    publishVertical(collection = 'edicole', pollInterval = 'PT1M') {
      const sourceId = collection === 'edicole' ? 'ci-vertical' : 'ci-vertical-' + collection;
      const envelope = publication(5, 'Library').envelope;
      const b = envelope.bundle;
      b.bundleId = 'bundle-' + sourceId;
      envelope.sourceId = b.source.sourceId = b.semanticMapping.sourceType.sourceId = sourceId;
      Object.assign(b.source, { sourceKind: 'EXTERNAL_API', acquisitionMode: 'PULL' });
      b.bindingRef = 'gateway://sources/ci';
      b.syncProfile = { pollInterval, bootstrap: 'FULL_SNAPSHOT', incremental: 'CHANGE_TOKEN', pageSize: 10,
        retryBackoffSeconds: 5, operationalPolicy: { timeZone: 'UTC', misfireToleranceSeconds: 60, sourceTimeoutSeconds: 20,
          maxRetryAttempts: 10, maxRetryElapsedSeconds: 3600, incidentDedupWindowSeconds: 300, operationalRetentionDays: 30,
          operationalVisibilityClass: 'TENANT_OPERATIONAL' } };
      b.extractionProfile.sync = { mode: 'CURSOR', deltaModes: ['CURSOR'], pageSize: 10, bootstrap: 'CURSOR_FROM_START',
        deletions: 'EXPLICIT', maxLateness: 'PT10M', epoch: 'journal', retention: 'P7D', retainedFrom: null };
      const execution = b.extractionProfile.runtime.execution;
      b.extractionProfile.runtime = { execution };
      Object.assign(execution, { acquisitionMode: 'VERTICAL_SOURCE_V1', adapterId: 'vertical-source-v1',
        adapterProfileRef: 'adapter://vertical-source/1', observationPolicy: 'PROVENANCE_OBSERVED_AT',
        readParameters: { api: { collection, schemaVersion: 'v1', fieldsSha256: fieldsDigest(verticalFields), deltaMode: 'CURSOR', pageSize: 10 } } });
      delete b.checksum;
      envelope.checksum = b.checksum = 'sha256:' + digest(JSON.stringify(b, sorted));
      vertical.set(collection, { envelope, fields: verticalFields, schemaVersion: 'v1', journal: [[
        { id: 'library', revision: 1, changedAt: '2026-11-24T10:00:00Z', op: 'UPSERT',
          properties: { id: 'library', name: 'Library' } },
      ]] });
      return envelope.publicationId;
    },
    confirmVertical(collection = 'edicole') {
      const envelope = activeVertical(collection).envelope;
      const b = envelope.bundle;
      envelope.timeZeroConfirmation ??= { receiptId: randomUUID(), tenantId: tenant, collection,
        publicationRef: b.bundleId + ':' + b.bundleVersion + ':' + b.checksum };
    },
    verticalDelta() {
      const changedAt = '2026-11-24T10:01:00Z';
      activeVertical('cantieri').journal.push([
        { id: 'new', revision: 1, op: 'UPSERT', changedAt, properties: { id: 'new', name: 'New' } },
        { id: 'library', revision: 2, op: 'UPSERT', changedAt, properties: { id: 'library', name: 'Updated' } },
        { id: 'new', revision: 2, op: 'DELETE', changedAt },
        { id: 'new', revision: 3, op: 'DELETE', changedAt: '2026-11-24T10:01:01Z' },
      ]);
      const lane = activeVertical('edicole');
      lane.fields = changedFields;
      lane.schemaVersion = 'v2';
      lane.journal.push([
        { id: 'suspended', revision: 1, op: 'UPSERT', changedAt, properties: { id: 'suspended', name: 'Revised', zone: null } },
      ]);
    },
    reviseVertical({ incidentKey, observedSchemaRef }) {
      const lane = activeVertical('edicole');
      const previous = lane.envelope;
      const b = structuredClone(previous.bundle);
      b.bundleVersion = String(previous.publicationSequence + 1);
      b.createdFromOnboardingVersion = randomUUID();
      b.schemaChangeActivation = { incidentKey, observedSchemaRef, parentVersionId: previous.onboardingVersionId };
      Object.assign(b.extractionProfile.runtime.execution.readParameters.api,
        { schemaVersion: lane.schemaVersion, fieldsSha256: fieldsDigest(lane.fields) });
      delete b.checksum;
      b.checksum = 'sha256:' + digest(JSON.stringify(b, sorted));
      const { timeZeroConfirmation, ...metadata } = previous;
      lane.envelope = { ...metadata, publicationId: randomUUID(), publicationSequence: previous.publicationSequence + 1,
        onboardingVersionId: b.createdFromOnboardingVersion, checksum: b.checksum, bundle: b };
      return lane.envelope.publicationId;
    },
    changeEdicoleSchemaBeforeReturn() {
      const lane = activeVertical('edicole');
      lane.schemaVersion = 'v3';
      lane.journal.push([]);
    },
    appendCantieriReturnDelta() {
      const lane = activeVertical('cantieri');
      lane.journal.push([lane.journal[1].at(-1), { id: 'return', revision: 1, op: 'UPSERT',
        changedAt: '2026-11-24T10:02:00Z', properties: { id: 'return', name: 'After return' } }]);
      lane.journal.push([]);
    },
  };
  const server = createServer(async (req, res) => {
    const url = new URL(req.url, 'http://localhost');
    function reply(status, data) {
      res.writeHead(status, { 'Content-Type': Buffer.isBuffer(data) ? 'text/csv' : 'application/json' });
      res.end(Buffer.isBuffer(data) ? data : JSON.stringify(data));
    }
    try {
      if (url.pathname === '/.well-known/openid-configuration') {
        return reply(200, { issuer: fixture.noticeIssuer, jwks_uri: fixture.noticeIssuer + '/jwks',
          token_endpoint: fixture.noticeIssuer + '/token', authorization_endpoint: fixture.noticeIssuer + '/auth',
          id_token_signing_alg_values_supported: ['RS256'] });
      }
      if (url.pathname === '/jwks') return reply(200, { keys: [jwk] });
      const noticeSource = req.method === 'POST'
        && url.pathname.match(/^\/api\/onboarding\/v1\/sources\/(ci-vertical(?:-cantieri)?)\/schema-surveillance$/)?.[1];
      if (noticeSource) {
        if (req.headers.authorization || req.headers['x-ouf-gateway-verified'] !== 'true'
            || req.headers['x-ouf-service-principal'] !== 'workload' || req.headers['x-ouf-tenant-id'] !== tenant
            || req.headers['x-ouf-actor-type'] !== 'SERVICE'
            || !req.headers['x-ouf-granted-scopes']?.split(' ').includes(noticeScope + ':' + tenant + ':' + noticeSource)) {
          return reply(403, {});
        }
      } else if (req.headers.authorization !== 'Bearer ' + token) return reply(403, {});
      if (req.method === 'OPTIONS' && url.pathname === rowPath)
        return reply(fixture.rowRoute === 'compatible' ? 200 : 503, {});
      if (req.method === 'GET') {
        const publications = '/api/onboarding/v1/runtime/publications';
        const envelopes = Array.from(vertical.values(), lane => lane.envelope);
        if (url.pathname === publications) return reply(200, { items: [current?.envelope, ...envelopes].filter(Boolean), nextAfter: '' });
        const envelope = envelopes.find(row => url.pathname === publications + '/' + row.sourceId + '/active');
        if (envelope) return reply(200, envelope);
        if (url.pathname.startsWith('/api/internal/v1/handoffs/api:')) {
          const handoff = apiHandoffs.get(url.pathname.split('/').at(-1));
          if (!handoff) return reply(404, { code: 'UDP_HANDOFF_NOT_FOUND' });
          return reply(200, { handoff_id: handoff.handoffId, source_id: handoff.sourceIdentity.sourceId,
            ingestion_run_id: handoff.ingestionRunId, outcome: handoff.operation === 'TOMBSTONE'
              ? (handoff.sourceIdentity.sourceObjectId === 'new' && String(handoff.sourceIdentity.sourceRevision) === '3'
                ? 'REVISION_ADVANCED' : 'RETIRED') : 'APPLIED' });
        }
        if (current && url.pathname === publications + '/' + current.envelope.sourceId + '/active') return reply(200, current.envelope);
        if (url.pathname === '/api/semantic/v1/references:resolve') {
          const pin = current?.envelope.bundle.semanticReferenceBindings.find(p => p.semanticId === url.searchParams.get('semanticId'));
          assert.ok(pin);
          for (const field of ['revisionId', 'publicationSetId']) assert.equal(url.searchParams.get(field), pin[field]);
          return reply(200, { semantic_id: pin.semanticId, semantic_version: pin.semanticVersion, revision_id: pin.revisionId,
            publication_set_id: pin.publicationSetId, status: 'ACTIVE', ...(pin === map && {
              artifact_type: 'VALUE_MAP', definition: pin.definition, definitionSha256: pin.definitionSha256,
            }) });
        }
        if (current && url.pathname === '/internal/object-storage/v1/content' && url.searchParams.get('ref') === current.ref) {
          fixture.objectReads++;
          if (fixture.holdObjectRead) {
            res.setHeader('Retry-After', '30');
            return reply(503, {});
          }
          return reply(200, current.csv);
        }
      }
      if (req.method === 'POST') {
        const chunks = [];
        for await (const chunk of req) chunks.push(chunk);
        const bodyText = Buffer.concat(chunks).toString('utf8');
        const body = JSON.parse(bodyText);
        if (url.pathname === '/internal/sources/v1/fetch') {
          fixture.verticalFetches++;
          const p = body.parameters;
          if (p.resource === 'COLLECTIONS') return reply(200, { schemaVersion: 'catalogue', collections:
            [...vertical.keys()].map(collection =>
              ({ collection, epoch: 'journal', retainedFrom: null, deltaModes: ['CURSOR'], deletions: 'EXPLICIT' })) });
          const lane = activeVertical(p.collection);
          assert.equal(body.bindingRef, lane.envelope.bundle.bindingRef);
          assert.notEqual(p.collection, 'pending', 'an unconfirmed publication reached the origin');
          const { journal } = lane;
          // The next page changes rendering after the held handoff has been admitted.
          if (p.collection === 'cantieri' && fixture.cantieriSchemaChanged
              && p.resource === 'ITEMS' && p.cursor === 'after-return') {
            lane.returnSchemaObserved = true;
          }
          const changed = fixture.cantieriSchemaChanged && lane.returnSchemaObserved;
          const schemaVersion = changed ? 'v2' : lane.schemaVersion;
          const fields = changed ? changedFields : lane.fields;
          if (p.resource === 'SCHEMA') return reply(200, { collection: p.collection, schemaVersion,
            fieldsSha256: fieldsDigest(fields), fields });
          assert.equal(p.resource, 'ITEMS');
          assert.equal(p.mode, 'CURSOR');
          assert.ok(p.cursor === undefined || cursorTokens.includes(p.cursor));
          const page = p.cursor === undefined ? 0 : cursorTokens.indexOf(p.cursor) + 1;
          return reply(200, { collection: p.collection, mode: 'CURSOR', epoch: 'journal', schemaVersion,
            fieldsSha256: fieldsDigest(fields), next: journal[page] ? cursorTokens[page] : p.cursor,
            hasMore: page + 1 < journal.length, items: journal[page] ?? [] });
        }
        if (noticeSource) {
          assert.equal(Object.hasOwn(body, 'detail'), false);
          assert.match(body.incidentKey, new RegExp('^ingestion:' + tenant + ':' + noticeSource + ':[0-9a-f-]{36}$'));
          const status = fixture.holdSchemaNotice ? 503 : 200;
          if (status === 200 && !noticeIds.has(body.incidentKey)) {
            assert.equal(body.state, 'OPEN');
            noticeIds.set(body.incidentKey, randomUUID());
          }
          const receipt = status === 200 ? { noticeId: noticeIds.get(body.incidentKey) } : {};
          fixture.schemaNotices.push({ status, signal: body, receipt });
          return reply(status, receipt);
        }
        if (url.pathname === '/api/semantic/v1/references:resolve-batch') {
          assert.ok(Array.isArray(body.references) && body.references.length > 0);
          const pins = body.references.map(ref => {
            const pin = [semantic, map].find(candidate => ['semanticId', 'revisionId', 'publicationSetId']
              .every(field => candidate[field] === ref[field]));
            assert.ok(pin, 'requested reference is outside the fixture registry');
            return pin;
          });
          fixture.referenceBatches++;
          return reply(200, { contract: 'ouf.semantic.reference-batch.v1', registryVersion: 'fixture-v1',
            results: pins.map((pin, index) => ({ ...body.references[index], index, outcome: 'RESOLVED', resolved: {
              semantic_id: pin.semanticId, semantic_version: pin.semanticVersion, revision_id: pin.revisionId,
              publication_set_id: pin.publicationSetId, status: 'ACTIVE', artifact_type: pin === map ? 'VALUE_MAP' : 'PROPERTY',
              content_hash: 'fixture', publication_checksum: 'fixture', ...(pin === map && { definitionSha256: pin.definitionSha256 }),
            } })) });
        }
        if (url.pathname === '/api/internal/v1/lake/objects') {
          const content = Buffer.from(body.contentBase64, 'base64');
          const hash = 'sha256:' + digest(content);
          assert.equal(body.contentHash, hash);
          if (fixture.dropLakeReceipt && body.zone === 'NORMALIZED') {
            fixture.dropLakeReceipt = false;
            fixture.droppedWrite = body;
            return res.destroy();
          }
          if (fixture.droppedWrite?.idempotencyKey === body.idempotencyKey) {
            assert.deepEqual(body, fixture.droppedWrite);
            fixture.reconciledWrite = true;
          }
          const objectRef = 'lake:' + body.idempotencyKey;
          if (body.zone === 'RAW') fixture.rawObjects.set(objectRef, JSON.parse(content));
          if (body.zone === 'NORMALIZED') fixture.normalizedObjects.set(body.runId, JSON.parse(content));
          return reply(201, { durable: true, contentHash: hash, objectRef });
        }
        if (url.pathname === '/api/internal/v1/handoffs') {
          if (body.apiObservation) {
            assert.ok(Array.from(vertical.values()).some(lane => lane.envelope.sourceId === body.sourceIdentity.sourceId));
            if (body.sourceIdentity.sourceId === 'ci-vertical-cantieri' && body.sourceIdentity.sourceObjectId === 'return') {
              const status = fixture.holdVerticalAck ? 503 : 201;
              assert.match(body.handoffId, /^api:[a-f0-9]{64}$/);
              fixture.verticalReturnAttempts.push({ handoffId: body.handoffId, bodyText, status });
              if (status === 503) {
                res.setHeader('Retry-After', '15');
                return reply(status, {});
              }
            }
            if (apiHandoffs.has(body.handoffId)) assert.deepEqual(body, apiHandoffs.get(body.handoffId));
            apiHandoffs.set(body.handoffId, body);
            return reply(201, { durable: true, receiptRef: 'udp://handoffs/' + body.handoffId });
          }
          assert.equal(Object.hasOwn(body, 'propertyProvenance'), false, 'ROW reached legacy intake');
          fixture.deliveries.push(body);
          fixture.deliveryBodies.push(bodyText);
          if (!fixture.holdAck) {
            const accepted = fixture.acceptedHandoffs.get(body.handoffId);
            if (accepted) assert.equal(bodyText, accepted);
            else fixture.acceptedHandoffs.set(body.handoffId, bodyText);
          }
          if (fixture.holdAck) {
            res.setHeader('Retry-After', '30');
            return reply(503, {});
          }
          return reply(201, { durable: true, receiptRef: 'udp://handoffs/' + body.handoffId });
        }
        if (url.pathname === rowPath) {
          assert.equal(body.propertyProvenance?.version, 1);
          assert.ok(body.propertyProvenance.row);
          assert.ok(req.headers['idempotency-key']);
          fixture.rowAttempts.push({ handoffId: body.handoffId, bodyText,
            key: req.headers['idempotency-key'], route: fixture.rowRoute });
          if (fixture.rowRoute !== 'compatible') {
            res.setHeader('Retry-After', '15');
            return reply(fixture.rowRoute === 'missing' ? 404 : 503, {});
          }
          const accepted = fixture.acceptedHandoffs.get(body.handoffId);
          if (accepted) assert.equal(bodyText, accepted);
          else fixture.acceptedHandoffs.set(body.handoffId, bodyText);
          const receipt = { durable: true, receiptRef: 'udp://handoffs/' + body.handoffId };
          if (fixture.dropRowReceipt) {
            fixture.dropRowReceipt = false;
            const encoded = JSON.stringify(receipt);
            res.writeHead(201, { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(encoded) });
            return res.write(encoded.slice(0, 1), () => res.destroy());
          }
          return reply(201, receipt);
        }
      }
      reply(404, {});
    } catch (error) {
      fixture.error = error;
      reply(500, {});
    }
  });
  await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
  fixture.port = server.address().port;
  fixture.noticeIssuer = 'http://127.0.0.1:' + fixture.port;
  fixture.noticeScope = noticeScope;
  const base64url = value => Buffer.from(JSON.stringify(value)).toString('base64url');
  const iat = Math.floor(Date.now() / 1000);
  const unsigned = base64url({ alg: 'RS256', kid: jwk.kid }) + '.' + base64url({
    iss: fixture.noticeIssuer, aud: 'gateway', sub: 'fixture-ingestion', azp: 'workload', acr: '1',
    iat, exp: iat + 3600, ouf_actor_type: 'SERVICE', tenant_id: tenant, scope: noticeScopes.join(' '),
  });
  token = unsigned + '.' + sign('RSA-SHA256', Buffer.from(unsigned), privateKey).toString('base64url');
  await writeFile(dir + '/token', token, { mode: 0o444 });
  const origin = 'http://127.0.0.1:' + server.address().port;
  fixture.close = () => server.close();
  fixture.verifyRowCapability = async () => {
    const response = await fetch(origin + rowPath, {
      method: 'OPTIONS', headers: { Authorization: 'Bearer ' + token }, signal: AbortSignal.timeout(5000),
    });
    await response.arrayBuffer();
    return response.ok;
  };
  fixture.args = [
    '--ouf.ingestion.activation.enabled=true', '--ouf.ingestion.execution.enabled=true',
    '--ouf.ingestion.activation.token-file=/fixture/token', '--ouf.ingestion.activation.tenant-id=' + tenant,
    '--ouf.ingestion.activation.poll-ms=500', '--ouf.ingestion.execution.poll-delay-ms=500',
    '--ouf.ingestion.gateway-read.enabled=true', '--ouf.ingestion.gateway-read.issuer=' + issuer,
    '--ouf.ingestion.gateway-read.audience=gateway', '--ouf.ingestion.gateway-read.workload=workload',
    '--ouf.ingestion.gateway-read.key-file=/fixture/key', '--ouf.authorization.bundle-file=/fixture/policy',
    '--ouf.authorization.bundle-id=fixture', '--ouf.authorization.bundle-version=1',
    '--ouf.authorization.bundle-sha256=' + digest(policy),
  ];
  // Same signed receipt and owner-policy boundaries as GatewayReadReceiptVerifierTest
  // and OperationalOwnerAuthorizationTest. Each request binds its own body and audit headers.
  fixture.read = async (base, operation, args = { sourceId: source, limit: 10 }, subject = 'reader') => {
    const path = '/api/internal/v1/ingestion/operations/' + operation;
    const body = JSON.stringify(args);
    const iat = Math.floor(Date.now() / 1000);
    const receipt = { v: 1, purpose: 'ingestion-read-owner', method: 'POST', path, bodyHash: digest(body),
      capability: 'ouf.ingestion.' + (operation === 'delta' ? 'delta.read' : operation),
      iat, exp: iat + 30, issuer, audience: 'gateway', workload: 'workload',
      actor: 'HUMAN', subject, tenant, acr: '1', roles: '', scope, idempotencyKey: randomUUID(),
      correlationId: randomUUID(), attemptId: randomUUID(), decisionRef: 'decision:fixture' };
    const encoded = Buffer.from(JSON.stringify(receipt)).toString('base64url');
    const signature = createHmac('sha256', key).update('ouf-ingestion-read-owner-v1.' + encoded).digest('base64url');
    const response = await fetch(base + path, { method: 'POST', body, signal: AbortSignal.timeout(5000), headers: {
      'Content-Type': 'application/json', 'X-OUF-Ingestion-Read-Receipt': encoded + '.' + signature,
      'X-Correlation-ID': receipt.correlationId, 'X-Tool-Attempt-ID': receipt.attemptId, 'Idempotency-Key': receipt.idempotencyKey,
    } });
    assert.equal(response.status, 200, operation);
    const page = await response.json();
    assert.equal(page.authorization, 'AUTHORIZED', operation + ': authorization');
    assert.equal(page.partial, false, operation + ': incomplete page');
    return page.items;
  };
  fixture.readMixed = (base, operation) => fixture.read(base, operation, { limit: 50 }, collectionReader);
  return fixture;
}
