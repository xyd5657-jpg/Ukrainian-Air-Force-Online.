'use strict';
// Ukrainian Air Defense 3D — онлайн-сервер (WebSocket, без зависимостей). Запуск: node server.js  (Node 18+)
const http=require('http'),cr=require('crypto'),fs=require('fs'),pa=require('path');
const PORT=+process.env.PORT||8080,DBF=pa.join(__dirname,'players.json'),HTML=pa.join(__dirname,'Ukrainian_Air_Force_3D.html'),GRACE=90e3,DUR=+process.env.MATCH_MS||300e3,MAXP=8,GUID='258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
let db={};try{db=JSON.parse(fs.readFileSync(DBF,'utf8'))}catch(e){}
let svt=0;const save=()=>{clearTimeout(svt);svt=setTimeout(()=>fs.writeFile(DBF,JSON.stringify(db),()=>{}),400)};
const U=new Map(),R=new Map(),C=new Set(),AB='ABCDEFGHJKLMNPQRSTUVWXYZ23456789',
gen=n=>Array.from({length:n},()=>AB[cr.randomInt(AB.length)]).join(''),cn=(s,n)=>String(s==null?'':s).replace(/[<>&"']/g,'').trim().slice(0,n),mp=x=>(x|0)>=0&&(x|0)<4?x|0:0;
/* ---- минимальный WebSocket (RFC 6455) ---- */
function wr(s,op,p){const l=p.length;let h;if(l<126)h=Buffer.from([128|op,l]);else if(l<65536)h=Buffer.from([128|op,126,l>>8,l&255]);else{h=Buffer.alloc(10);h[0]=128|op;h[1]=127;h.writeBigUInt64BE(BigInt(l),2)}if(!s.destroyed)s.write(Buffer.concat([h,p]))}
function rd(c){for(;;){const b=c.buf;if(b.length<2)return;let l=b[1]&127,o=2;if(l==126){if(b.length<4)return;l=b.readUInt16BE(2);o=4}else if(l==127){if(b.length<10)return;l=Number(b.readBigUInt64BE(2));o=10}
 const m=b[1]&128;if(l>65536)return c.sock.destroy();if(b.length<o+(m?4:0)+l)return;const k=m?b.slice(o,o+4):null;o+=m?4:0;const p=Buffer.from(b.slice(o,o+l));if(k)for(let i=0;i<l;i++)p[i]^=k[i&3];c.buf=b.slice(o+l);
 const op=b[0]&15;if(op==8){wr(c.sock,8,Buffer.alloc(0));return c.sock.end()}if(op==9)wr(c.sock,10,p);else if(op==10)c.alive=1;else if(op==1||op==0){c.fr=Buffer.concat([c.fr,p]);if(c.fr.length>65536)return c.sock.destroy();if(b[0]&128){const t=c.fr.toString();c.fr=Buffer.alloc(0);try{msg(c,JSON.parse(t))}catch(e){}}}}}
/* ---- игроки ---- */
const snd=(u,o)=>{if(u&&u.c)u.c.send(o)},sd=u=>{db[u.id]={token:u.token,name:u.name,fc:u.fc,fr:[...u.fr]};save()},pubU=u=>({id:u.id,name:u.name,team:u.team,k:u.k,d:u.d,s:u.s,on:!!u.c});
function mku(id,d){const u={id,token:d.token,name:d.name,fc:d.fc,fr:new Set(d.fr),rq:new Set(),room:null,team:0,k:0,d:0,s:0,hp:100,al:1,c:null,gt:0,hr:0,ht:0,ct:0,st:null};U.set(id,u);return u}
for(const id in db)mku(id,db[id]);
const flist=u=>[...u.fr].map(i=>U.get(i)).filter(Boolean).map(f=>({id:f.id,name:f.name,on:!!f.c,room:f.room?1:0})),
fpush=u=>{if(u&&u.c)u.c.send({t:'fr',l:flist(u),q:[...u.rq].map(i=>({id:i,name:(U.get(i)||{}).name}))})},pres=u=>u.fr.forEach(i=>fpush(U.get(i))),
fr2=(a,b)=>{a.fr.add(b.id);b.fr.add(a.id);a.rq.delete(b.id);b.rq.delete(a.id);sd(a);sd(b);fpush(a);fpush(b)};
/* ---- комнаты ---- */
const rinfo=r=>({code:r.code,name:r.name,pub:r.pub,map:r.map,host:r.host,state:r.state,max:MAXP,t0:r.t0,dur:DUR,ps:[...r.ps].map(i=>pubU(U.get(i)))}),
rsend=(r,o,ex)=>r.ps.forEach(i=>{if(i!=ex)snd(U.get(i),o)}),rup=r=>rsend(r,{t:'room',r:rinfo(r)}),
startMsg=(r,u,re)=>({t:'start',map:r.map,w:r.w,h:r.h,t0:r.t0,dur:DUR,team:u.team,re:re?1:0,now:Date.now()}),
plist=()=>[...R.values()].filter(r=>r.pub).map(r=>({code:r.code,name:r.name,map:r.map,n:r.ps.size,max:MAXP,state:r.state})),
newRoom=(u,o)=>{let k;do k=gen(5);while(R.has(k));const r=Object.assign({code:k,name:'Комната',pub:false,map:0,host:u.id,state:'lobby',ps:new Set(),t0:0,auto:0,w:0,h:12},o);R.set(k,r);return r};
function join(u,r){if(!r)return snd(u,{t:'err',x:'Комната не найдена'});if(r.ps.size>=MAXP&&!r.ps.has(u.id))return snd(u,{t:'err',x:'Комната заполнена'});if(u.room&&u.room!=r.code)leave(u);
 u.room=r.code;if(!r.ps.has(u.id)){const n=[0,0];r.ps.forEach(i=>n[U.get(i).team]++);u.team=n[0]>n[1]?1:0;u.k=u.d=u.s=0;u.hp=100;u.al=1}r.ps.add(u.id);rup(r);pres(u);if(r.state=='play')snd(u,startMsg(r,u))}
function leave(u){const r=R.get(u.room);u.room=null;clearTimeout(u.gt);if(!r)return;r.ps.delete(u.id);snd(u,{t:'room',r:null});if(!r.ps.size){R.delete(r.code);clearTimeout(r.tm);return}if(r.host==u.id)r.host=[...r.ps][0];rsend(r,{t:'left',i:u.id});rup(r);pres(u)}
function begin(r){if(r.state=='play')return;r.state='play';r.auto=0;r.t0=Date.now()+4000;r.w=cr.randomInt(4);r.h=[8,12,15,19,22][cr.randomInt(5)];r.ps.forEach(i=>{const u=U.get(i);u.k=u.d=u.s=0;u.hp=100;u.al=1;u.st=null});rup(r);r.ps.forEach(i=>snd(U.get(i),startMsg(r,U.get(i))));r.tm=setTimeout(()=>fin(r),4000+DUR)}
function fin(r){if(r.state!='play')return;r.state='lobby';clearTimeout(r.tm);const res=[...r.ps].map(i=>pubU(U.get(i))).sort((a,b)=>b.s-a.s),tt=[0,0];res.forEach(p=>tt[p.team]+=p.s);rsend(r,{t:'end',res,tt});rup(r);if(r.mm&&r.ps.size>1)r.auto=Date.now()+15000}
/* ---- подключение / переподключение ---- */
function hello(c,m){let u=U.get(m.id);if(!(u&&u.token===m.token)){const id=cr.randomBytes(4).toString('hex');u=mku(id,{token:cr.randomBytes(12).toString('hex'),name:cn(m.name,16)||'Пилот'+id.slice(0,3),fc:gen(6),fr:[]});sd(u)}
 if(u.c&&u.c!==c){u.c.send({t:'bye',x:'Вход с другого устройства'});u.c.u=null;u.c.sock.end()}
 clearTimeout(u.gt);c.u=u;u.c=c;const nm=cn(m.name,16);if(nm&&nm!=u.name){u.name=nm;sd(u)}
 c.send({t:'welcome',id:u.id,token:u.token,name:u.name,fc:u.fc});fpush(u);pres(u);const r=R.get(u.room);if(r){c.send({t:'room',r:rinfo(r)});rup(r);if(r.state=='play')c.send(startMsg(r,u,1))}else u.room=null}
function gone(c){C.delete(c);const u=c.u;if(!u||u.c!==c)return;u.c=null;pres(u);const r=R.get(u.room);if(r)rup(r);u.gt=setTimeout(()=>{if(!u.c)leave(u)},GRACE)}
/* ---- обработка сообщений ---- */
function msg(c,m){if(!m||typeof m.t!='string')return;const now=Date.now();if(now-c.w>1000){c.w=now;c.n=0}if(++c.n>90)return;if(m.t=='hello')return hello(c,m);const u=c.u;if(!u)return;const r=R.get(u.room);
 switch(m.t){
 case 'ping':c.send({t:'pong',x:m.x});break;
 case 'name':u.name=cn(m.name,16)||u.name;sd(u);if(r)rup(r);pres(u);break;
 case 'rooms':c.send({t:'rooms',l:plist()});break;
 case 'create':{if(u.room)leave(u);join(u,newRoom(u,{name:cn(m.name,24)||u.name,pub:!!m.pub,map:mp(m.map)}));break}
 case 'join':join(u,R.get(cn(m.code,5).toUpperCase()));break;
 case 'quick':{if(u.room)leave(u);let b=[...R.values()].filter(x=>x.pub&&x.mm&&x.state=='lobby'&&x.ps.size<MAXP).sort((a,z)=>z.ps.size-a.ps.size)[0];if(!b)b=newRoom(u,{name:'Авто-матч',pub:true,mm:1,map:mp(m.map)});join(u,b);if(b.ps.size>1&&!b.auto)b.auto=Date.now()+10000;break}
 case 'leave':leave(u);break;
 case 'map':if(r&&r.host==u.id&&r.state=='lobby'){r.map=mp(m.map);rup(r)}break;
 case 'team':if(r&&r.state=='lobby'){u.team=m.team?1:0;rup(r)}break;
 case 'start':if(r&&r.host==u.id&&r.state=='lobby')begin(r);break;
 case 'chat':{const x=cn(m.x,200);if(r&&x&&now-u.ct>400){u.ct=now;rsend(r,{t:'chat',i:u.id,n:u.name,x,tm:u.team})}break}
 case 'fadd':{const f=[...U.values()].find(z=>z.fc==cn(m.code,6).toUpperCase());if(!f||f==u)return snd(u,{t:'err',x:'Код друга не найден'});if(u.fr.has(f.id))return snd(u,{t:'note',x:'Уже в друзьях'});if(u.rq.has(f.id)){fr2(u,f);break}f.rq.add(u.id);fpush(f);snd(f,{t:'note',x:u.name+' хочет добавить вас в друзья'});snd(u,{t:'note',x:'Запрос отправлен: '+f.name});break}
 case 'facc':if(u.rq.has(m.id)){const f=U.get(m.id);if(f)fr2(u,f);u.rq.delete(m.id);fpush(u)}break;
 case 'frem':{const f=U.get(m.id);u.fr.delete(m.id);u.rq.delete(m.id);sd(u);if(f){f.fr.delete(u.id);sd(f);fpush(f)}fpush(u);break}
 case 'inv':{const f=U.get(m.id);if(r&&f&&u.fr.has(f.id))snd(f,{t:'inv',n:u.name,code:r.code,rn:r.name});break}
 case 'st':if(r&&r.state=='play'&&Array.isArray(m.p)&&m.p.length==8&&now-u.hr>=40){u.hr=now;u.st=m.p;rsend(r,{t:'st',i:u.id,p:m.p},u.id)}break;
 case 'hit':{if(!r||r.state!='play'||now<r.t0||!u.al||now-u.ht<60)return;const v=U.get(m.v);if(!v||v==u||v.room!=u.room||!v.al||v.team==u.team)return;u.ht=now;const a=u.st,b=v.st;if(a&&b&&Math.hypot(a[0]-b[0],a[1]-b[1],a[2]-b[2])>4500)return;
  v.hp-=m.d>20?60:3;snd(v,{t:'dmg',hp:v.hp,by:u.id});if(v.hp<=0){v.al=0;v.d++;u.k++;u.s+=3;rsend(r,{t:'kill',k:u.id,v:v.id});rup(r)}break}
 case 'dead':if(r&&r.state=='play'&&u.al){u.al=0;u.d++;rsend(r,{t:'kill',k:null,v:u.id});rup(r)}break;
 case 'resp':u.al=1;u.hp=100;break}}
/* ---- HTTP + upgrade ---- */
const srv=http.createServer((q,s)=>{if(q.url=='/health')return s.end(JSON.stringify({online:C.size,rooms:R.size}));
 fs.readFile(HTML,(e,d)=>{if(e){s.writeHead(404);return s.end('Положите Ukrainian_Air_Force_3D.html рядом с server.js')}s.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-cache'});s.end(d)})});
srv.on('upgrade',(q,sock)=>{const k=q.headers['sec-websocket-key'];if(!k)return sock.destroy();
 sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+cr.createHash('sha1').update(k+GUID).digest('base64')+'\r\n\r\n');sock.setNoDelay(true);
 const c={sock,buf:Buffer.alloc(0),fr:Buffer.alloc(0),alive:1,u:null,n:0,w:0,send:o=>wr(sock,1,Buffer.from(JSON.stringify(o)))};C.add(c);
 sock.on('data',d=>{c.buf=Buffer.concat([c.buf,d]);rd(c)});sock.on('close',()=>gone(c));sock.on('error',()=>sock.destroy())});
setInterval(()=>{const n=Date.now();R.forEach(r=>{if(r.auto&&r.state=='lobby'&&n>r.auto){if(r.ps.size>1)begin(r);else r.auto=0}})},1000);
setInterval(()=>C.forEach(c=>{if(!c.alive)return c.sock.destroy();c.alive=0;wr(c.sock,9,Buffer.alloc(0))}),15000);
srv.listen(PORT,()=>console.log('UAD3D online server: http://localhost:'+PORT));
