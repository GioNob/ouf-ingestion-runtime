import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {existsSync, readFileSync, readdirSync} from 'node:fs';
import {fileURLToPath} from 'node:url';
import {join} from 'node:path';

const root=fileURLToPath(new URL('.',import.meta.url));
const bytes=name=>readFileSync(join(root,name));
const load=name=>JSON.parse(bytes(name));
const sha=data=>'sha256:'+createHash('sha256').update(data).digest('hex');
function canonical(x) {
  if (Array.isArray(x)) return '['+x.map(canonical).join(',')+']';
  if (x!==null && typeof x==='object')
    return '{'+Object.keys(x).sort().map(k=>JSON.stringify(k)+':'+canonical(x[k])).join(',')+'}';
  if (typeof x==='number') assert(Number.isSafeInteger(x));
  if (typeof x==='string') assert(x.isWellFormed());
  return JSON.stringify(x);
}
const hash=x=>sha(canonical(x));

const pack=load('manifest.json');
assert.equal(pack.version,'ouf.codelist.v3');
function inventory(dir='') {
  return readdirSync(join(root,dir),{withFileTypes:true}).flatMap(item=>{
    assert(!item.isSymbolicLink());
    const key=dir+item.name;
    return item.isDirectory()?inventory(key+'/'):[key];
  });
}
const files=inventory().filter(f=>f!=='manifest.json').sort();
assert.deepEqual(files,Object.keys(pack.files).sort());
for (const name of files) {
  const data=bytes(name);
  assert(!data.includes(13),name);
  assert.equal(sha(data),pack.files[name],name);
}
assert.deepEqual(Object.keys(pack.engine).sort(),['G14.java','Neighbors.java','Projection.java','RowIndex.java']);
const src=join(root,'../../src/main/java/ouf/codelist/v3');
if (existsSync(src)) for (const [file,digest] of Object.entries(pack.engine))
  assert.equal(sha(readFileSync(join(src,file))),digest,file);
assert.equal(hash(pack.engine),pack.engineHash);
assert.equal(sha(bytes('g14.txt')),pack.listsHash);
const defs=load('ouf.codelist.v3.schema.json').$defs;
// The current engine first, then the earlier ones that give every cell the same outcome.
assert.deepEqual(defs.rule.properties.engineHash.enum,[pack.engineHash,...pack.equivalentEngines]);
assert.equal(defs.rule.properties.listsHash.const,pack.listsHash);
const oracle=load('oracle.json');
assert(oracle.length>1);
const classes={POSITIVE:0,NEGATIVE:0,DOUBT:0};
for (const group of oracle) for (const [, ,kind,id,reason] of group.cases) {
  assert(Object.hasOwn(classes,kind) && reason);
  assert.equal(id!==null,kind==='POSITIVE');
  classes[kind]++;
}
assert(Object.values(classes).every(n=>n>=200));
const {manifest,pages}=load('index.json');
const {indexHash,...body}=manifest;
assert.equal(hash(body),indexHash);
assert.equal(pages.length,body.pages.length);
let count=0,last='';
for (const [number,page] of pages.entries()) {
  for (const k of ['indexRef','revisionId','generation']) assert.equal(page[k],manifest[k]);
  assert.equal(page.number,number);
  const conceptCount=page.concepts.length;
  assert(conceptCount>0 && conceptCount<=256 && (number===pages.length-1 || conceptCount===256));
  assert.deepEqual(body.pages[number],{number,conceptCount,pageHash:hash(page)});
  for (const {iri} of page.concepts) {
    assert(iri>last);
    last=iri;
  }
  count+=conceptCount;
}
assert.equal(count,body.conceptCount);
const {schemeIri,edition,revisionId,snapshotHash}=body;
assert.equal(hash({schemeIri,edition,revisionId,concepts:pages.flatMap(page=>page.concepts)}),snapshotHash);
let rows=0,rejections=0;
const vectors=files.filter(f=>f.startsWith('vectors/') && f.endsWith('.json'));
assert(vectors.length>0);
for (const file of vectors) {
  const {published,receipt,evidence,cases,reject}=load(file);
  const {rule,ruleHash,verification}=published;
  assert(rule.engineHash===pack.engineHash || pack.equivalentEngines.includes(rule.engineHash));
  assert.equal(rule.listsHash,pack.listsHash);
  assert.equal(hash(rule),ruleHash,file);
  assert.equal(hash(receipt),verification.receiptHash,file);
  assert.equal(receipt.assessmentRef,verification.assessmentRef);
  assert.equal(receipt.ruleHash,ruleHash);
  assert.equal(rule.indexHash,indexHash);
  assert.equal(rule.snapshotHash,snapshotHash);
  assert.equal(receipt.indexHash,indexHash);
  assert.equal(receipt.evidenceHash,hash(evidence));
  for (const [k,v] of Object.entries(evidence.context)) assert.equal(receipt[k],v);
  const counts=()=>({total:0,positive:0,negative:0,doubt:0,missing:0});
  const distinct=counts(),weighted=counts();
  const observations=new Map(evidence.observations.map(o=>[canonical(o.input),o.frequency]));
  assert.equal(observations.size,evidence.observations.length);
  for (const {expected,input} of cases) {
    const key=canonical(input),n=observations.get(key);
    assert(n>0 && observations.delete(key));
    assert.equal('iri' in expected,expected.class==='POSITIVE');
    assert.equal('alternatives' in expected,expected.class==='DOUBT');
    if (expected.alternatives) {
      assert(expected.alternatives.length>0 && expected.alternatives.length<=5);
      assert.equal(new Set(expected.alternatives).size,expected.alternatives.length);
    }
    const field=expected.reason==='FIELD_MISSING'?'missing':expected.class.toLowerCase();
    distinct[field]++;
    weighted[field]+=n;
    distinct.total++;
    weighted.total+=n;
    assert.deepEqual(expected.originals,input);
    assert.equal(expected.ruleHash,ruleHash);
    assert.equal(expected.indexHash,indexHash);
    assert.deepEqual(expected.target,rule.target);
    rows++;
  }
  assert.equal(observations.size,0);
  assert.deepEqual(distinct,receipt.distinct);
  assert.deepEqual(weighted,receipt.rows);
  assert.equal(receipt.status,weighted.positive===0?'INCOMPATIBLE':weighted.doubt+weighted.negative?'VERIFIED_PARTIAL':'VERIFIED');
  rejections+=reject.length;
}
const stages=load('negotiation.json');
for (const {message,pinned,supportsV2,supportsV3,expected} of stages) {
  assert.equal(message.extensions.length,1);
  const accepted=message.extensions[0]===pinned && (pinned==='ouf.codelist.v3'?supportsV3:pinned==='ouf.codelist.v2'?supportsV2:pinned==='ouf.codelist.v1');
  assert.equal(expected,accepted?'ACCEPT':'CODELIST_VERSION_UNSUPPORTED');
}
console.log({manifest:sha(bytes('manifest.json')),classes,vectors:vectors.length,rows,rejections,negotiations:stages.length});
