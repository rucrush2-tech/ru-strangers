const {randomUUID,randomBytes,createHmac}=require('node:crypto');

// Single-server room, like the existing matchmaking queue. Never broadcast session data.
module.exports=function campus({io,config,store,rate,allowed,clean,inspect,blocked,report,fail}) {
  const members=new Set(), salt=randomBytes(32);
  const alias=sid=>'RU Student · '+createHmac('sha256',salt).update(sid).digest('hex').slice(0,6).toUpperCase();
  let messages=[],loaded=false,queue=Promise.resolve();
  function serial(job,ack){
    queue=queue.then(async()=>{
      const db=store();
      if(db&&!loaded){messages=(await db.findOne({_id:'recent'}))?.items||[];loaded=true;}
      await job(db);
    }).catch(()=>{fail();ack({ok:false});});
  }
  function visible(s,m){return !blocked(s.data.sid,m.sid);}
  function view(s,m){
    const {id,text,name,t,gender,avatar}=m, parent=messages.find(x=>x.id===m.reply);
    return {id,text,name,t,gender,avatar,mine:s.data.sid===m.sid,hearts:m.likes.length,liked:m.likes.includes(s.data.sid),
      quote:parent&&visible(s,parent)?parent.text.slice(0,80):''};
  }
  function count(){const n=new Set([...members].map(s=>s.data.sid)).size;for(const s of members)s.emit('campus:count',n);}
  async function save(db,next){
    if(db)await db.updateOne({_id:'recent'},{$set:{items:next}},{upsert:true});
    messages=next;
  }
  function refresh(s){s.emit('campus:list',messages.filter(m=>visible(s,m)).map(m=>view(s,m)));}
  function attach(s){
    const data=s.data, sid=data.sid;
    function leave(){if(members.delete(s))count();}
    s.on('disconnect',leave);s.on('campus:leave',leave);
    s.on('campus:action',(p,ack)=>{
      if(!p||typeof ack!=='function')return;
      const no=()=>ack({ok:false});
      if(!allowed(s,'actTimes',10000,18))return no();
      serial(async db=>{
        const c=config();
        if(data.banned||!s.connected||c.maintenance||p.version!==`campus-v3-${c.revision||0}`)return no();
        if(p.op==='join'&&p.agreed===true){members.add(s);refresh(s);count();return ack({ok:true});}
        if(!members.has(s))return no();
        const target=messages.find(m=>m.id===p.id&&visible(s,m));
        if(p.op==='send'){
          if(rate(s)||typeof p.text!=='string'||p.text.length>Math.min(c.length,1000)||inspect(p.text))return no();
          const text=clean(p.text.trim()).trim(),t=Date.now();
          if(!text||messages.some(m=>m.sid===sid&&t-m.t<5000&&m.text===text))return no();
          const prof=data.profile,m={id:randomUUID(),name:prof?.username||alias(sid),gender:prof?.gender||'',avatar:prof?.avatar||0,sid,text,t,likes:[],reply:target?.id||''};
          await save(db,[...messages.slice(-49),m]);
          for(const u of members)if(visible(u,m))u.emit('campus:new',view(u,m));
        }else if(target&&p.op==='heart'&&c.reactions!==false){
          const likes=new Set(target.likes);if(!likes.delete(sid)&&likes.size<500)likes.add(sid);
          const updated={...target,likes:[...likes]};
          await save(db,messages.map(m=>m===target?updated:m));
          for(const u of members)if(visible(u,updated))u.emit('campus:update',view(u,updated));
        }else if(target&&p.op==='report'&&sid!==target.sid&&allowed(s,'reportTimes',60000,3)){
          await report(target);
        }else return no();
        ack({ok:true});
      },ack);
    });
  }
  function remove(id,ack){serial(async db=>{
    await save(db,messages.filter(m=>m.id!==id));members.forEach(refresh);ack({ok:true});
  },ack);}
  return {attach,remove};
};
