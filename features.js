'use strict';
const crypto = require('node:crypto');
const departments = ['CSE','ICE','EEE','ACCE','MSE','English','Bangla','History','Law','Economics','Physics','Chemistry','Mathematics','Statistics','Pharmacy','Botany','Zoology','Psychology','Sociology','Accounting','Marketing','Finance','Management','Geography','Anthropology','Genetics','Biochemistry','Political Science','Mass Communication','Public Administration','Philosophy','Fine Arts','Agronomy','Fisheries','Veterinary','Geology','Applied Mathematics','Arabic','Islamic Studies','Islamic History','Folklore','Music','Theatre','International Relations','Social Work','Population Science','Physical Education','Clinical Psychology','Education','Banking','Tourism','IBA','Urdu','Persian','Sanskrit','Ceramics','Drawing','Graphic Design','Law and Land Administration','Crop Science'];
function preferences(p){
  return {dept:departments.includes(p?.dept)?p.dept:'',batch:/^20[12]\d$/.test(String(p?.batch))?String(p.batch):'',mode:['text','voice'].includes(p?.mode)?p.mode:'',receive:p?.receive!==false&&p?.mode!=='text'};
}
function score(a,b){return ['dept','batch','mode'].reduce((n,k)=>n+(a?.[k]&&a[k]===b?.[k]?3:0),0);}
function canTalk(socket,partner,room){return !!(room && partner?.connected && !partner.data.banned && socket.data.prefs?.receive && partner.data.prefs?.receive);}
function editText(p,clean,inspect,limit){
  if(p.op==='delete')return '⊘';
  const text=typeof p.text==='string'?p.text.trim():'';
  if(p.op!=='edit'||!text||text.length>limit||inspect(text))return null;
  return clean(text);
}
const digest=value=>crypto.createHash('sha256').update(value).digest('hex');
// Device grants never replace an existing identity or expose the original device ID.
function recovery(io,db){
  io.use(async(s,next)=>{
    const device=s.handshake.auth?.device;
    if(!device)return next();
    try{
      if(!db()||typeof device!=='string'||!/^[a-f0-9]{64}$/.test(device))throw Error();
      const user=await db().users.findOne({devices:digest(device)},{projection:{sid:1}});
      if(!user)throw Error();
      s.data.restored=user.sid;next();
    }catch{next(new Error('recovery unavailable'));}
  });
}
async function recover(users,sid,profile,p){
  if(!users)return {ok:false};
  if(p.op==='issue'&&profile){
    const code=crypto.randomBytes(16).toString('hex');
    const r=await users.updateOne({sid},{$set:{recoveryHash:digest(code)}});
    return r.matchedCount?{ok:true,code}:{ok:false};
  }
  if(p.op==='restore'&&!profile&&typeof p.code==='string'&&/^[a-f0-9]{32}$/.test(p.code)){
    const device=crypto.randomBytes(32).toString('hex');
    const r=await users.updateOne({recoveryHash:digest(p.code)},{$unset:{recoveryHash:''},$push:{devices:{$each:[digest(device)],$slice:-4}}});
    if(r.modifiedCount)return {ok:true,device};
  }
  return {ok:false};
}
async function audioInfo(cloud,id,fallbackDur){
  const safeDur=Math.max(1,Math.min(60,Math.round(Number(fallbackDur)||1)));
  try{
    const encoded=String(id).split('/').map(encodeURIComponent).join('/');
    const url='https://api.cloudinary.com/v1_1/'+cloud.name+'/resources/video/upload/'+encoded+'?media_metadata=true';
    const response=await fetch(url,{headers:{Authorization:'Basic '+Buffer.from(cloud.key+':'+cloud.secret).toString('base64')},signal:AbortSignal.timeout(1800),redirect:'error'});
    if(!response.ok)return {dur:safeDur,bytes:0};
    const d=await response.json();
    const meta=d.video_metadata||{};
    const video=d.has_video||meta.has_video||d.video?.codec||meta.video?.codec||d.width>0||d.height>0;
    if(d.public_id!==id||video||d.has_audio===false||meta.has_audio===false||d.is_audio===false||meta.is_audio===false||(Number.isInteger(d.bytes)&&d.bytes>3145728))return null;
    const seconds=Number(d.duration??meta.duration);
    if(!(seconds>=0.9&&seconds<=61))return null;
    const dur=Math.min(60,Math.round(seconds));
    return {dur,bytes:Number.isInteger(d.bytes)&&d.bytes>0?d.bytes:0};
  }catch{
    return {dur:safeDur,bytes:0};
  }
}
module.exports={departments,preferences,score,canTalk,editText,recovery,recover,audioInfo};
