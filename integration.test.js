const {test}=require('node:test');
const assert=require('node:assert/strict');
const {once}=require('node:events');
const {spawn}=require('node:child_process');
const {io}=require('socket.io-client');
const {randomUUID}=require('node:crypto');
const {MongoMemoryServer}=require('mongodb-memory-server-core');
const features=require('./features');
const path=require('node:path');
const fs=require('node:fs');
test('Cloudinary Admin API audio metadata and invalid recordings',async t=>{
  const id='test/tone';
  const sample={public_id:id,bytes:80666,is_audio:true,has_audio:true,has_video:false,duration:5.041625};
  let data=sample;
  t.mock.method(globalThis,'fetch',async url=>{
    assert.equal(new URL(url).searchParams.get('media_metadata'),'true');
    return {ok:true,json:async()=>data};
  });
  const check=()=>features.audioInfo({name:'test'},id);
  assert.deepEqual(await check(),{dur:5,bytes:80666});
  data={public_id:id,bytes:80666,video_metadata:sample};
  assert.deepEqual(await check(),{dur:5,bytes:80666});
  for(const patch of [{has_video:true},{has_audio:false},{duration:undefined},{duration:70},{bytes:4000000},{public_id:'other'}]){
    data={...sample,...patch};assert.equal(await check(),null);
  }
});
test('preferences keep voice opt-out and boost common interests',()=>{
  assert.equal(features.preferences({mode:'text'}).receive,false);
  assert.equal(features.preferences({receive:false}).receive,false);
  assert.equal(features.score({dept:'CSE'},{dept:'CSE'}),3);
});
test('chat lifecycle on disposable MongoDB', {timeout:100000},async t=>{
  const db=await MongoMemoryServer.create({instance:{args:['--wiredTigerCacheSizeGB','0.25','--setParameter','diagnosticDataCollectionEnabled=false']},binary:{version:'8.0.12'}});
  // shutdown after stopping the child
  const port=30000+Math.floor(Math.random()*10000);
  const dir=fs.mkdtempSync(path.join(require('node:os').tmpdir(),'chat-'));
  const mock=path.join(dir,'media.cjs');
  fs.writeFileSync(mock,`require(${JSON.stringify(require.resolve('./features'))}).audioInfo=async()=>({dur:2,bytes:1500})`);
  const admin=randomUUID();
  const app=spawn(process.execPath,['-r',mock,require.resolve('./server')],{env:{PATH:process.env.PATH,ADMIN_PASSWORD:admin,PORT:String(port),MONGODB_URI:db.getUri(),CLOUDINARY_CLOUD_NAME:'test',CLOUDINARY_API_KEY:'test',CLOUDINARY_API_SECRET:'test'}});
  const clients=[];
  t.after(async()=>{for(const c of clients)c.disconnect();app.kill('SIGKILL');await db.stop();fs.rmSync(dir,{recursive:true,force:true})});
  const ready=new Promise((ok,no)=>{setTimeout(()=>no(Error('startup')),14000).unref();app.stdout.on('data',b=>{if(String(b).includes('running on port'))ok()});app.on('exit',()=>no(Error('exited')));app.stderr.on('data',b=>{if(String(b).includes('connection failed'))no(Error('test database unavailable'))})});
  await ready;console.log('ready');
  async function client(auth={}){const c=io(`http://127.0.0.1:${port}`,{auth:{sid:randomUUID(),...auth},transports:['websocket'],reconnection:false});clients.push(c);await Promise.race([once(c,'connect'),once(c,'connect_error').then(([e])=>{throw e})]);return c;}
  const ask=(c,key,p)=>c.timeout(3500).emitWithAck(key,p);
  const a=await client(),b=await client();
  for(const [c,username] of [[a,'Maple'],[b,'Cedar']])assert.ok((await ask(c,'profile-set',{username,gender:'Male'})).ok,'profile');
  assert.equal((await ask(a,'img-sign',{scope:'dm'})).ok,false);
  const matched=once(a,'matched',{signal:AbortSignal.timeout(6000)});a.emit('find',{agreed:true});b.emit('find',{agreed:true});const [{startedAt:started}]=await matched;console.log('matched');
  const signed=await ask(a,'voice-sign',{scope:'room',started});assert.ok(signed.ok);
  assert.ok((await ask(b,'preferences',{mode:'text'})).ok);
  assert.equal((await ask(a,'voice-sign',{scope:'room',started})).ok,false);
  await ask(b,'preferences',{});
  const m=await ask(a,'message',{text:'test',started});assert.ok(m.ok);
  assert.equal((await ask(b,'room-change',{started,id:m.id,op:'delete'})).ok,false);
  assert.ok((await ask(a,'room-change',{started,id:m.id,op:'edit',text:'hello'})).ok);
  assert.ok((await ask(a,'room-change',{started,id:m.id,op:'delete'})).ok);
  const c=await client(),newMatch=once(a,'matched',{signal:AbortSignal.timeout(6000)});c.emit('find',{agreed:true});a.emit('next');await newMatch;console.log('new match');
  assert.equal((await ask(a,'voice-send',{publicId:signed.publicId})).ok,false,'no cross-room delivery');
  a.emit('stop');
  const url=`http://127.0.0.1:${port}`;
  const login=await fetch(url+'/admin/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({password:admin})});
  const owner=io(url+'/admin',{auth:{token:(await login.json()).token},transports:['websocket'],reconnection:false});clients.push(owner);await once(owner,'connect',{signal:AbortSignal.timeout(3000)});
  const ops=(op,p)=>ask(owner,'ops',{op,...p});
  const users=await ops('users',{search:'Maple'});assert.equal(users.items.length,1);
  const sid=users.items[0].sid;assert.ok((await ops('verify',{sid,value:true})).ok);
  assert.ok((await ops('person',{sid})).user.verified);
  assert.ok((await ops('analytics',{period:'week'})).ok);
  assert.ok((await ops('log')).items.length>0);
  const peer={username:'Cedar'};
  assert.ok((await ask(a,'follow',peer)).ok);assert.ok((await ask(b,'follow',{username:'Maple'})).ok);
  const voice=await ask(a,'voice-sign',{scope:'dm',...peer});assert.ok(voice.ok);
  assert.ok((await ask(a,'voice-send',{...peer,publicId:voice.publicId})).ok);
  const sent=await ask(a,'dm-send',{...peer,text:'Hello'});assert.ok(sent.ok,'dm sent');
  const tools=(op,p)=>ask(a,'dm-tools',{...peer,op,id:sent.id,...p});
  assert.ok((await tools('edit',{text:'নতুন কথা'})).ok);
  assert.equal((await tools('search',{text:'কথা'})).items.length,1);
  assert.ok((await ask(b,'dm-tools',{op:'report',username:'Maple',id:sent.id,category:'abuse'})).ok);
  assert.ok((await tools('delete')).ok);
  assert.ok((await ask(a,'dm-history',peer)).messages.at(-1).deleted);
  const issue=await ask(a,'recovery',{op:'issue'});assert.ok(issue.ok);
  const d=await client(),restore=()=>ask(d,'recovery',{op:'restore',code:issue.code});const grant=await restore();assert.ok(grant.ok);assert.equal((await restore()).ok,false);
  const restored=await client({device:grant.device});assert.ok((await ask(restored,'dm-history',peer)).ok);
  assert.ok((await tools('block')).ok);assert.equal((await ask(a,'dm-send',{...peer,text:'hi'})).ok,false);
  const list=await ask(a,'blocked-list',{});assert.ok((await ask(a,'unblock-user',{id:list.items[0].id})).ok);
  assert.ok((await ask(a,'delete-account',{confirm:true})).ok);
});
