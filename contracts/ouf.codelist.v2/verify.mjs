import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {readFileSync, readdirSync} from 'node:fs';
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
assert.equal(pack.version,'ouf.codelist.v2');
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
  assert.equal(hash(rule),ruleHash,file);
  assert.equal(hash(receipt),verification.receiptHash,file);
  assert.equal(receipt.assessmentRef,verification.assessmentRef);
  assert.equal(receipt.ruleHash,ruleHash);
  assert.equal(rule.indexHash,indexHash);
  assert.equal(rule.snapshotHash,snapshotHash);
  assert.equal(receipt.indexHash,indexHash);
  assert.equal(receipt.evidenceHash,hash(evidence));
  for (const [k,v] of Object.entries(evidence.context)) assert.equal(receipt[k],v);
  for (const {expected,input} of cases) {
    assert.deepEqual(expected.originals,input);
    assert.equal(expected.ruleHash,ruleHash);
    assert.equal(expected.indexHash,indexHash);
    assert.deepEqual(expected.target,rule.target);
    rows++;
  }
  rejections+=reject.length;
}
const stages=load('negotiation.json');
for (const {message,pinned,supportsV2,expected} of stages) {
  assert.equal(message.extensions.length,1);
  const accepted=message.extensions[0]===pinned && (supportsV2 || pinned==='ouf.codelist.v1');
  assert.equal(expected,accepted?'ACCEPT':'CODELIST_VERSION_UNSUPPORTED');
}
console.log({manifest:sha(bytes('manifest.json')),vectors:vectors.length,rows,rejections,negotiations:stages.length});
