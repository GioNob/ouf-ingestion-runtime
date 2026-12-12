// Opt-in Linux integration suite. Local pinned images, isolated synthetic PostgreSQL and Gateway fixture only.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { mkdtemp } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { startFixture } from './ci/predecessor-fixture.mjs';

const exec = promisify(execFile);
const env = process.env;
assert.equal(env.OUF_LOT_RETURN_FIXTURE, 'synthetic');
for (const k of ['PGHOST','PGPORT','PGUSER','PGDATABASE','PGPASSWORD','LOT_TEST_PORT','LOT_TEST_NAME',
                 'LOT_PREDECESSOR_IMAGE','LOT_CANDIDATE_IMAGE']) assert.ok(env[k], k);
const network=env.LOT_TEST_NETWORK ?? 'host';
assert.match(network,/^(host|container:[a-z][a-z0-9-]+)$/);
assert.match(env.LOT_TEST_NAME, /^[a-z][a-z0-9-]+$/);
assert.match(env.LOT_TEST_PORT, /^\d{1,5}$/);
assert.ok(['localhost','127.0.0.1'].includes(env.PGHOST));
const jdbc = 'jdbc:postgresql://' + env.PGHOST + ':' + env.PGPORT + '/' + env.PGDATABASE;
const dbEnv = { OUF_ING_DB_URL: jdbc, OUF_ING_DB_USER: env.PGUSER, OUF_ING_DB_PASSWORD: env.PGPASSWORD };
const command = async (bin,args,extra={}) => {
  try {
    return (await exec(bin,args,{timeout:180000,env:{...env,...extra}})).stdout.trim();
  } catch { throw new Error('Failed isolated test command ' + bin); }
};
const docker = (...args) => command('docker',args,dbEnv);
const sql = query => command('psql',['-XqAt','-v','ON_ERROR_STOP=1','-c',query],
  {PGOPTIONS:'-c default_transaction_read_only=on -c search_path=ouf_ingestion,public'});
assert.equal(await sql("select current_setting('server_version_num')::int/10000=17 and to_regnamespace('ouf_ingestion') is null"),'t');
const old=env.LOT_PREDECESSOR_IMAGE, candidate=env.LOT_CANDIDATE_IMAGE;
assert.notEqual(old,candidate);
for(const image of [old,candidate]){
  assert.match(image,/^[a-zA-Z0-9._:/-]+@sha256:[a-f0-9]{64}$/);
  await docker('image','inspect','--format','{{.Id}}',image);
}
const dir=await mkdtemp(join(tmpdir(),'lot-return-'));
const fixture=await startFixture(join(dir,'fixture'));
const base='http://' + env.PGHOST + ':' + env.LOT_TEST_PORT;
const created=[];
async function until(check){
  const end=Date.now()+150000;
  do {
    if(fixture.error)throw fixture.error;
    const value=await check();
    if(value)return value;
    await sleep(500);
  }while(Date.now()<end);
  throw new Error('Timeout waiting for synthetic evidence');
}

async function start(role,image){
  const name=env.LOT_TEST_NAME+'-'+role;
  const id=await docker('run','--pull=never','-d','--network',network,'--name',name,'-v',dir+'/fixture:/fixture:ro',
      ...Object.keys(dbEnv).flatMap(k=>['-e',k]),image,'--server.address='+env.PGHOST,'--server.port='+env.LOT_TEST_PORT,
      '--spring.flyway.enabled=true','--spring.flyway.ignore-migration-patterns=*:future',
      '--ouf.ingestion.mapping-bundle.enabled=false','--ouf.ingestion.activation.gateway-url=http://'+env.PGHOST+':'+fixture.port,
      ...fixture.args);
  created.push(id);
  assert.equal(await docker('inspect','--format','{{.Image}}',id),await docker('image','inspect','--format','{{.Id}}',image));
  await until(async()=>{
    const r=await fetch(base+'/actuator/health/readiness',{signal:AbortSignal.timeout(2000)}).catch(()=>null);
    return r?.ok && (await r.json()).status==='UP';
  });
  return id;
}
async function handoff(pub,state){
  assert.match(pub,/^[a-f0-9-]{36}$/);
  return until(async()=>await sql(`select h.idempotency_key from handoff_outbox h join ing_run r using(run_id)
    where publication_id='${pub}' and h.state='${state}'`));
}
const evidence=()=>sql(`select jsonb_agg(jsonb_build_array(h.checkpoint_json,c.confirmed_page,c.confirmed_cursor,s.publication_enabled))
    from checkpoint_history h join api_cursor c on c.scope_id::text=h.checkpoint_json->>'scopeId'
    join ing_run r using(run_id) join ing_schedule s using(schedule_id)
    where h.checkpoint_json->>'schema'='ouf.delta-position.v1'`);
try{
  const first=await start('before',old);
  const pub=fixture.publish(1,'Library');
  const key=await handoff(pub,'ACKED');
  await docker('stop','-t','35',first);
  const next=await start('candidate',candidate);
  assert.equal(await handoff(pub,'ACKED'),key);
  assert.equal(await sql("select max(version::integer) from flyway_schema_history where success"),'30');
  await docker('stop','-t','35',next);
  // Same DB, candidate JVM. No concurrent scheduler. Exercise real fenced transaction and leave disabled scope.
  const log=await command('mvn',['-o','-B','-ntp','-Dtest=LotCheckpointPostgresTest','test'],dbEnv);
  assert.match(log,/Tests run: 1, Failures: 0, Errors: 0, Skipped: 0/);
  const saved=await evidence();
  const snapshots=JSON.parse(saved);
  assert.equal(snapshots.length,1);
  assert.deepEqual(snapshots[0].slice(1),[2,'after-base',false]);
  const contributions=()=>sql(`select count(*)||'/'||sum(jsonb_array_length(l.evidence_json->'contributions'))
    from api_occurrence o join api_event e on e.handoff_id=o.original_handoff join ing_lineage l using(lineage_id)
    where l.evidence_json ? 'contributions'`);
  assert.equal(await contributions(),'2/4');
  await start('return',old);
  assert.equal(await handoff(pub,'ACKED'),key);
  assert.ok((await fixture.read(base,'history')).some(x=>x.publication_id===pub));
  fixture.holdAck=true;
  const second=fixture.publish(2,'Archive');
  const pending=await handoff(second,'FAILED_RETRYABLE');
  fixture.holdAck=false;
  assert.equal(await handoff(second,'ACKED'),pending);
  assert.equal(await evidence(),saved);
  assert.equal(await contributions(),'2/4');
  console.log('Same DB, v1 retry and isolated snapshot retained',old,candidate);
}finally{
  fixture.close();
  for(const id of created)await docker('rm','-f',id);
}
