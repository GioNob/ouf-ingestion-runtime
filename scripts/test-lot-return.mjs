// Opt-in Linux integration suite. Local pinned images, isolated synthetic PostgreSQL and Gateway fixture only.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { createServer } from 'node:http';
import { promisify } from 'node:util';
import { mkdtemp, readdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { setTimeout as sleep } from 'node:timers/promises';
import { startFixture } from './ci/predecessor-fixture.mjs';
import { verifyImages } from '../src/test/js/lot-return-provenance.mjs';

const exec = promisify(execFile);
const env = process.env;
assert.equal(env.OUF_LOT_RETURN_FIXTURE, 'synthetic');
for (const k of ['PGHOST','PGPORT','PGUSER','PGDATABASE','PGPASSWORD','LOT_TEST_PORT','LOT_TEST_NAME',
                 'LOT_PREDECESSOR_IMAGE','LOT_CANDIDATE_IMAGE','LOT_PREDECESSOR_MANIFEST','LOT_CANDIDATE_MANIFEST'])
  assert.ok(env[k], k);
const network=env.LOT_TEST_NETWORK ?? 'host';
assert.match(network,/^(host|container:[a-z][a-z0-9-]+)$/);
assert.match(env.LOT_TEST_NAME, /^[a-z][a-z0-9-]+$/);
assert.match(env.LOT_TEST_PORT, /^\d{1,5}$/);
assert.ok(['localhost','127.0.0.1'].includes(env.PGHOST));
const jdbc = 'jdbc:postgresql://' + env.PGHOST + ':' + env.PGPORT + '/' + env.PGDATABASE;
const dbEnv = { OUF_ING_DB_URL: jdbc, OUF_ING_DB_USER: env.PGUSER, OUF_ING_DB_PASSWORD: env.PGPASSWORD };
const command = async (bin,args,extra={}) => {
  try {
    return (await exec(bin,args,{timeout:bin==='mvn'?480000:180000,env:{...env,...extra}})).stdout.trim();
  } catch { throw new Error('Failed isolated test command ' + bin); }
};
const docker = (...args) => command('docker',args,dbEnv);
const sql = query => command('psql',['-XqAt','-v','ON_ERROR_STOP=1','-c',query],
  {PGOPTIONS:'-c default_transaction_read_only=on -c search_path=ouf_ingestion,public'});
async function inspected(image,path){
  // docker load of the CI archive may have no registry digest. Never resolve a mutable tag.
  assert.match(image,/^(?:[a-zA-Z0-9][a-zA-Z0-9._:/-]*@)?sha256:[a-f0-9]{64}$/);
  const manifest=JSON.parse(await readFile(path,'utf8'));
  const [id,revision]=JSON.parse(await docker('image','inspect','--format',
      '[{{json .Id}},{{json (index .Config.Labels "org.opencontainers.image.revision")}}]',image));
  return {manifest,id,revision};
}
const previous=await inspected(env.LOT_PREDECESSOR_IMAGE,env.LOT_PREDECESSOR_MANIFEST);
const nextImage=await inspected(env.LOT_CANDIDATE_IMAGE,env.LOT_CANDIDATE_MANIFEST);
verifyImages(previous,nextImage,{
  head:await command('git',['rev-parse','HEAD']),
  tree:await command('git',['rev-parse','HEAD^{tree}']),
  reviewed:env.LOT_CANDIDATE_REVIEWED_SOURCE_COMMIT
});
const old=previous.id, candidate=nextImage.id;
assert.equal(await sql("select current_setting('server_version_num')::int/10000=17 and to_regnamespace('ouf_ingestion') is null"),'t');
const dir=await mkdtemp(join(tmpdir(),'lot-return-'));
const journal=join(dir,'journal');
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

async function start(role,image,{port=fixture.port,tenant,checksums=''}={}){
  const name=env.LOT_TEST_NAME+'-'+role;
  const id=await docker('run','--pull=never','-d','--network',network,'--name',name,'-v',dir+'/fixture:/fixture:ro',
      ...Object.keys(dbEnv).flatMap(k=>['-e',k]),image,'--server.address='+env.PGHOST,'--server.port='+env.LOT_TEST_PORT,
      '--spring.flyway.enabled=true','--spring.flyway.ignore-migration-patterns=*:future',
      '--ouf.ingestion.mapping-bundle.enabled=false','--ouf.ingestion.mapping-bundle.periodic-enabled=false',
      '--ouf.ingestion.mapping-bundle.publication-checksums='+checksums,
      '--ouf.ingestion.activation.gateway-url=http://'+env.PGHOST+':'+port,
      ...fixture.args.map(arg=>tenant && arg.startsWith('--ouf.ingestion.activation.tenant-id=')
          ?'--ouf.ingestion.activation.tenant-id='+tenant:arg));
  created.push(id);
  assert.equal(await docker('inspect','--format','{{.Image}}',id),image);
  await until(async()=>await docker('inspect','--format','{{.State.Running}}',id)==='true');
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
    where h.checkpoint_json->>'schema'='ouf.delta-position.v1' and not s.periodic_owned`);

// Compare all retained periodic rows after each predecessor boot, including unconsumed reservations.
async function retained(){
  const hash=createHash('sha256');
  // Keep the candidate volume isolated. The old image must not consume projected commands.
  const files=(await readdir(journal)).filter(name=>/\.(lot|control|history|grant|activation|json)$/.test(name)).sort();
  for(const [suffix,count] of [['.lot',1],['.history',2],['.grant',3],['.activation',3]])
    assert.equal(files.filter(name=>name.endsWith(suffix)).length,count);
  let vetoes=0;
  for(const name of files){
    const bytes=await readFile(join(journal,name));
    if(name.endsWith('.control') && JSON.parse(bytes).revoked===true)vetoes++;
    hash.update(name).update(bytes);
  }
  assert.equal(vetoes,1);
  for(const [table,filter] of [
    ['periodic_reservation','true'],['periodic_slot','true'],['ing_schedule','periodic_owned'],
    ['api_time_zero','periodic_t0 is not null'],['ing_run','source_id in (select source_id from periodic_reservation)'],
    ...['ing_partition','checkpoint_history','ing_lineage','api_delivery'].map(t=>[t,'run_id in (select run_id from periodic_slot)']),
    ...['api_cursor','api_page','api_occurrence','api_event','api_snapshot'].map(t=>[t,'scope_id in (select scope_id from periodic_slot)'])
  ]){
    const body=await sql(`select jsonb_agg(to_jsonb(t) order by to_jsonb(t)::text) from ${table} t where ${filter}`);
    assert.ok(body,table);
    hash.update(table).update(body);
  }
  return hash.digest('hex');
}
async function denyReserved({items,checksums}){
  assert.equal(items.length,4);
  const [active,observed,configured,control]=items;
  for(const item of items){
    assert.equal(item.tenantId,active.tenantId);
    assert.match(item.publicationId,/^[a-f0-9-]{36}$/);
    assert.match(item.checksum,/^sha256:[a-f0-9]{64}$/);
    assert.equal(item.sourceStatus,item===control?'DISABLED':'ENABLED');
  }
  const stored=(await sql("select checksum from periodic_reservation order by checksum")).split('\n');
  assert.deepEqual(stored,[active.checksum,observed.checksum].sort());
  assert.deepEqual(checksums.split(','),[...stored,configured.checksum].sort());
  assert.equal(await sql(`select count(*) from periodic_reservation
    where preflight_hash is null and checksum='${observed.checksum}'`),'1');
  let visits=0,unexpected=0;
  const server=createServer((req,res)=>{
    if(req.method!=='GET'||req.url.split('?')[0]!=='/api/onboarding/v1/runtime/publications'){
      unexpected++;
      res.writeHead(403).end();
      return;
    }
    visits++;
    res.writeHead(200,{'Content-Type':'application/json'}).end(JSON.stringify({items,nextAfter:''}));
  });
  await new Promise((ok,fail)=>server.once('error',fail).listen(0,env.PGHOST,ok));
  try{
    const id=await start('denials',old,{tenant:active.tenantId,port:server.address().port,checksums});
    // The disabled, unreserved control proves this image actually decoded the discovery page.
    await until(async()=>visits>=2 && await sql(`select count(*) from ing_schedule
      where publication_id='${control.publicationId}' and state='DISABLED' and not publication_enabled`)==='1');
    await docker('stop','-t','35',id);
    assert.equal(unexpected,0);
    for(const item of [observed,configured]){
      for(const table of ['ing_schedule','ing_run','api_time_zero'])
        assert.equal(await sql(`select count(*) from ${table} where publication_id='${item.publicationId}'`),'0');
    }
  }finally{server.close();}
}
try{
  const first=await start('before',old);
  const pub=fixture.publish(1,'Library');
  const key=await handoff(pub,'ACKED');
  assert.equal(await sql("select max(version::integer) from flyway_schema_history where success"),'30');
  await docker('stop','-t','35',first);
  const next=await start('candidate',candidate);
  assert.equal(await handoff(pub,'ACKED'),key);
  assert.equal(await sql("select max(version::integer) from flyway_schema_history where success"),'32');
  const written=fixture.publish(2,'Museum');
  const writtenKey=await handoff(written,'ACKED');
  assert.notEqual(writtenKey,key);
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
    where l.evidence_json ? 'contributions' and not exists(select 1 from periodic_slot s where s.run_id=l.run_id)`);
  assert.equal(await contributions(),'2/4');
  const run=await command('mvn',['-o','-B','-ntp','-Dtest=PeriodicWorkersPostgresTest',
    '-Douf.test.periodic-journal='+journal,'test'],dbEnv);
  assert.match(run,/Tests run: 1, Failures: 0, Errors: 0, Skipped: 0/);
  const slots=[...run.matchAll(/^PERIODIC_SLOT_EVIDENCE=(.+)$/gm)].map(m=>JSON.parse(m[1]));
  assert.deepEqual(slots.map(s=>s.sequenceNo),[1,2,3]);
  assert.deepEqual(slots.map(s=>!!s.receiptHash),[true,false,false]);
  const positions=slots.flatMap(s=>s.positions);
  assert.deepEqual(positions.map(p=>p.page),[1,2,3,4,5,6]);
  assert.equal(new Set(positions.flatMap(p=>p.handoffs.map(h=>h.hash))).size,12);
  const proofs=await sql(`select string_agg(h.checkpoint_json->>'proof',',' order by l.sequence_no)
    from checkpoint_history h join periodic_slot l using(run_id)`);
  assert.equal(slots.map(s=>s.checkpointProof).join(','),proofs);
  const match=run.match(/^PERIODIC_RETURN=([A-Za-z0-9+/]+=*)\r?$/m);
  assert.ok(match,'Missing candidate inventory');
  const probes=JSON.parse(Buffer.from(match[1],'base64').toString('utf8'));
  assert.equal(await sql(`select count(*)||'/'||count(reconciled_at)||'/'||count(receipt_ack_at)
    from periodic_slot`),'3/3/1');
  assert.equal(await sql(`select count(*) from ing_schedule where periodic_owned
    and not publication_enabled and lease_owner is null`),'1');
  assert.equal(await sql(`select count(*) from checkpoint_history join periodic_slot using(run_id)`),'3');
  const before=await retained();
  await denyReserved(probes);
  assert.equal(await retained(),before);
  const returned=await start('return',old,{checksums:probes.checksums});
  assert.equal(await handoff(pub,'ACKED'),key);
  assert.equal(await handoff(written,'ACKED'),writtenKey);
  const history=await fixture.read(base,'history');
  for(const id of [pub,written])assert.ok(history.some(x=>x.publication_id===id));
  fixture.holdAck=true;
  const second=fixture.publish(3,'Archive');
  const pending=await handoff(second,'FAILED_RETRYABLE');
  fixture.holdAck=false;
  assert.equal(await handoff(second,'ACKED'),pending);
  assert.ok((await fixture.read(base,'history')).some(x=>x.publication_id===second));
  await docker('stop','-t','35',returned);
  assert.equal(await retained(),before);
  assert.equal(await evidence(),saved);
  assert.equal(await contributions(),'2/4');
  for(const slot of slots)console.log('PERIODIC_SLOT_EVIDENCE='+JSON.stringify(slot));
  console.log('D-080 V30 -> V32 -> #72, v1 retry, 3 denials, 3 checkpoints retained',old,candidate,before);
}finally{
  fixture.close();
  for(const id of created)await docker('rm','-f',id);
}
