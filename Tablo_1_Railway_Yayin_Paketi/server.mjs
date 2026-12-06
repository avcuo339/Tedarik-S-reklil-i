import {createServer} from 'node:http';
import {createHash, createHmac, randomBytes, randomUUID, scryptSync, timingSafeEqual} from 'node:crypto';
import {createReadStream, createWriteStream, mkdirSync, readFileSync, renameSync, unlinkSync} from 'node:fs';
import {join} from 'node:path';
import {Transform} from 'node:stream';
import {pipeline} from 'node:stream/promises';
import {DatabaseSync} from 'node:sqlite';

const {ADMIN_PASSWORD, SESSION_SECRET, RAILWAY_VOLUME_MOUNT_PATH, PORT='3000'}=process.env;
const admin=process.env.ADMIN_USERNAME||'omer.avcu';
const viewers=new Map(Object.entries(JSON.parse(process.env.VIEWER_ACCOUNTS||'{}')));
for(const [name,password] of viewers){
 if(!name||name!==name.trim()||name===admin||typeof password!=='string'||password.length<12){
  throw Error('VIEWER_ACCOUNTS için benzersiz kullanıcı adları ve en az 12 karakterli şifreler gerekli.');
 }
}
if(!ADMIN_PASSWORD||ADMIN_PASSWORD.length<12||!SESSION_SECRET||SESSION_SECRET.length<32){
 throw Error('ADMIN_PASSWORD (en az 12 karakter) ve SESSION_SECRET (en az 32 karakter) gerekli.');
}
const folder=RAILWAY_VOLUME_MOUNT_PATH||process.env.DATA_DIR;
if(!folder) throw Error('Kalıcı arşiv için Railway Volume bağlayın.');
mkdirSync(folder,{recursive:true});
const db=new DatabaseSync(join(folder,'archive.db'));
db.exec(`PRAGMA journal_mode=WAL;
 CREATE TABLE IF NOT EXISTS reports(id TEXT PRIMARY KEY, source TEXT NOT NULL, name TEXT NOT NULL, savedAt INTEGER NOT NULL);
 CREATE TABLE IF NOT EXISTS selected(source TEXT PRIMARY KEY, id TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS settings(name TEXT PRIMARY KEY, value TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS viewer_accounts(name TEXT PRIMARY KEY, salt TEXT, digest TEXT);`);
const html=readFileSync(new URL('./index.html',import.meta.url));
const districts=[
 ["DENİZLİ", "ACIPAYAM", "ACIPAYAM-TAVAS"],
 ["DENİZLİ", "BEYAĞAÇ", "ACIPAYAM-TAVAS"],
 ["DENİZLİ", "KALE", "ACIPAYAM-TAVAS"],
 ["DENİZLİ", "SERİNHİSAR", "ACIPAYAM-TAVAS"],
 ["DENİZLİ", "TAVAS", "ACIPAYAM-TAVAS"],
 ["DENİZLİ", "ÇAMELİ", "ACIPAYAM-TAVAS"],
 ["AYDIN", "EFELER", "AYDIN-MERKEZ"],
 ["AYDIN", "GERMENCİK", "AYDIN-MERKEZ"],
 ["AYDIN", "KOÇARLI", "AYDIN-MERKEZ"],
 ["AYDIN", "KÖŞK", "AYDIN-MERKEZ"],
 ["AYDIN", "İNCİRLİOVA", "AYDIN-MERKEZ"],
 ["MUĞLA", "BODRUM", "BODRUM"],
 ["AYDIN", "KARPUZLU", "ÇİNE"],
 ["AYDIN", "ÇİNE", "ÇİNE"],
 ["DENİZLİ", "BAKLAN", "ÇİVRİL-ÇAL-ÇARDAK"],
 ["DENİZLİ", "BEKİLLİ", "ÇİVRİL-ÇAL-ÇARDAK"],
 ["DENİZLİ", "BOZKURT", "ÇİVRİL-ÇAL-ÇARDAK"],
 ["DENİZLİ", "ÇAL", "ÇİVRİL-ÇAL-ÇARDAK"],
 ["DENİZLİ", "ÇARDAK", "ÇİVRİL-ÇAL-ÇARDAK"],
 ["DENİZLİ", "ÇİVRİL", "ÇİVRİL-ÇAL-ÇARDAK"],
 ["DENİZLİ", "HONAZ", "DENİZLİ-MERKEZ"],
 ["DENİZLİ", "MERKEZEFENDİ", "DENİZLİ-MERKEZ"],
 ["DENİZLİ", "PAMUKKALE", "DENİZLİ-MERKEZ"],
 ["AYDIN", "DİDİM", "DİDİM"],
 ["MUĞLA", "FETHİYE", "FETHİYE"],
 ["MUĞLA", "SEYDİKEMER", "FETHİYE"],
 ["AYDIN", "KUŞADASI", "KUŞADASI"],
 ["MUĞLA", "DATÇA", "MARMARİS-DATÇA"],
 ["MUĞLA", "MARMARİS", "MARMARİS-DATÇA"],
 ["MUĞLA", "MİLAS", "MİLAS"],
 ["MUĞLA", "KAVAKLIDERE", "MUĞLA-MERKEZ"],
 ["MUĞLA", "MENTEŞE", "MUĞLA-MERKEZ"],
 ["MUĞLA", "ULA", "MUĞLA-MERKEZ"],
 ["MUĞLA", "YATAĞAN", "MUĞLA-MERKEZ"],
 ["AYDIN", "BOZDOĞAN", "NAZİLLİ-KUYUCAK"],
 ["AYDIN", "BUHARKENT", "NAZİLLİ-KUYUCAK"],
 ["AYDIN", "KARACASU", "NAZİLLİ-KUYUCAK"],
 ["AYDIN", "KUYUCAK", "NAZİLLİ-KUYUCAK"],
 ["AYDIN", "NAZİLLİ", "NAZİLLİ-KUYUCAK"],
 ["AYDIN", "SULTANHİSAR", "NAZİLLİ-KUYUCAK"],
 ["AYDIN", "YENİPAZAR", "NAZİLLİ-KUYUCAK"],
 ["MUĞLA", "DALAMAN", "ORTACA"],
 ["MUĞLA", "KÖYCEĞİZ", "ORTACA"],
 ["MUĞLA", "ORTACA", "ORTACA"],
 ["DENİZLİ", "BABADAĞ", "SARAYKÖY-BULDAN"],
 ["DENİZLİ", "BULDAN", "SARAYKÖY-BULDAN"],
 ["DENİZLİ", "GÜNEY", "SARAYKÖY-BULDAN"],
 ["DENİZLİ", "SARAYKÖY", "SARAYKÖY-BULDAN"],
 ["AYDIN", "SÖKE", "SÖKE"]
];
const sources=new Set(['workbook','Kesintiler','Trafolar','CRM','OSOS','Ihbar','Tum_Kesintiler','SCADA','Is_Emirleri','Loglar']);
const active=(source,id)=>db.prepare('SELECT id FROM selected WHERE source=? AND id=?').get(source,id);
const report=(source,id)=>db.prepare('SELECT * FROM reports WHERE source=? AND id=?').get(source,id);
const select=db.prepare('INSERT INTO selected VALUES (?,?) ON CONFLICT(source) DO UPDATE SET id=excluded.id');
const removeSelection=db.prepare('DELETE FROM selected WHERE source=?');
const same=(a,b)=>timingSafeEqual(createHash('sha256').update(a).digest(),createHash('sha256').update(b).digest());
const viewerAccount=db.prepare('SELECT salt,digest FROM viewer_accounts WHERE name=?');
const putViewer=db.prepare('INSERT INTO viewer_accounts VALUES (?,?,?) ON CONFLICT(name) DO UPDATE SET salt=excluded.salt,digest=excluded.digest');
const digestPassword=(password,salt)=>scryptSync(password,salt,32).toString('hex');
function accountState(name){
 if(name===admin) return {password:ADMIN_PASSWORD,stamp:ADMIN_PASSWORD};
 const local=viewerAccount.get(name);
 if(local) return local.digest ? {...local,stamp:local.salt+local.digest} : null;
 const password=viewers.get(name);
 return password ? {password,stamp:password} : null;
}
const sign=(value,password)=>createHmac('sha256',SESSION_SECRET).update(value).update('\0').update(password).digest('base64url');
const cookieValue=(req)=>req.headers.cookie?.split(';').map(part=>part.trim()).find(part=>part.startsWith('tablo_session='))?.slice(14);
function accountFor(req){
 const token=cookieValue(req);
 if(!token) return null;
 const [encoded,expiry,tag,...extra]=token.split('.');
 if(extra.length||!tag||!/^\d+$/.test(expiry)||Number(expiry)<=Date.now()) return null;
 const name=Buffer.from(encoded,'base64url').toString('utf8');
 const state=accountState(name);
 return state&&same(tag,sign(encoded+'.'+expiry,state.stamp))?name:null;
}
const cookie=(value,age)=>`tablo_session=${value}; Path=/; HttpOnly; SameSite=Strict; Max-Age=${age}${process.env.RAILWAY_ENVIRONMENT ? '; Secure' : ''}`;
const json=(res,status,body)=>{res.writeHead(status,{'Content-Type':'application/json; charset=utf-8'});res.end(JSON.stringify(body));};
async function body(req){
 let size=0;
 const chunks=[];
 for await(const chunk of req){
  size+=chunk.length;
  if(size>8192) throw Error('Geçersiz istek.');
  chunks.push(chunk);
 }
 return JSON.parse(Buffer.concat(chunks));
}
let attempts=0, windowStart=0;
async function api(req,res,path){
 if(req.method!=='GET'&&req.headers['x-tablo-archive']!=='1') return json(res,403,{error:'Geçersiz istek.'});
 if(path==='/api/login'&&req.method==='POST'){
  if(Date.now()-windowStart>60000){windowStart=Date.now();attempts=0;}
  if(attempts>=20) return json(res,429,{error:'Çok fazla giriş denemesi. Bir dakika sonra tekrar deneyin.'});
  attempts++;
  const {username,password}=await body(req);
  const state=typeof username==='string'?accountState(username):null;
  const accepted=state&&typeof password==='string'&&password.length<=256&&(
   state.salt?same(digestPassword(password,state.salt),state.digest):same(password,state.password)
  );
  if(!accepted){
   return json(res,401,{error:'Kullanıcı adı veya şifre hatalı.'});
  }
  attempts=0;
  const expiry=String(Date.now()+8*60*60*1000);
  const value=Buffer.from(username).toString('base64url')+'.'+expiry;
  res.setHeader('Set-Cookie',cookie(value+'.'+sign(value,state.stamp),28800));
  return json(res,200,{ok:true});
 }
 if(path==='/api/logout'&&req.method==='POST'){
  res.setHeader('Set-Cookie',cookie('',0));
  return json(res,200,{ok:true});
 }
 const account=accountFor(req);
 if(!account) return json(res,401,{error:'Paneli görüntülemek için giriş yapın.'});
 const owner=account===admin;
 if(path==='/api/districts'&&req.method==='GET') return json(res,200,{districts});
 if(path==='/api/users'){
  if(!owner) return json(res,403,{error:'Bu işlem yalnızca yöneticiye açık.'});
  if(req.method==='GET'){
   const names=new Set(viewers.keys());
   for(const row of db.prepare('SELECT name,digest IS NOT NULL AS active FROM viewer_accounts').all()){
    if(row.active) names.add(row.name);
    else names.delete(row.name);
   }
   return json(res,200,{users:[...names].sort((a,b)=>a.localeCompare(b,'tr'))});
  }
  if(req.method==='POST'||req.method==='DELETE'){
   const {username,password}=await body(req);
   if(typeof username!=='string'||!username||username!==username.trim()||username===admin){
    return json(res,400,{error:'Geçerli bir izleyici kullanıcı adı yazın.'});
   }
   if(req.method==='DELETE'){
    if(!accountState(username)) return json(res,404,{error:'İzleyici hesabı bulunamadı.'});
    putViewer.run(username,null,null);
    return json(res,200,{ok:true});
   }
   if(!/^[a-zA-Z0-9._-]{2,64}$/.test(username)||typeof password!=='string'||password.length<12||password.length>256){
    return json(res,400,{error:'Kullanıcı adı 2–64, şifre 12–256 karakter olmalı.'});
   }
   if(accountState(username)) return json(res,409,{error:'Bu kullanıcı adı zaten kayıtlı.'});
   const salt=randomBytes(16).toString('hex');
   putViewer.run(username,salt,digestPassword(password,salt));
   return json(res,201,{ok:true});
  }
 }
 if(path==='/api/archive'&&req.method==='GET'){
  const selected=db.prepare('SELECT source,id FROM selected').all().map(({source,id})=>[source,id]);
  const entries=owner?db.prepare('SELECT * FROM reports ORDER BY savedAt DESC').all():selected.map(([source,id])=>report(source,id));
  return json(res,200,{owner,selected,entries:entries.filter(Boolean).map(({name,...row})=>({...row,file:{name}}))});
 }
 const [, , , source, action, id]=path.split('/');
 if(!path.startsWith('/api/archive/')||!sources.has(source)) return json(res,404,{error:'İşlem bulunamadı.'});
 if(req.method==='GET'&&action==='file'){
  if((!owner&&!active(source,id??''))||!report(source,id??'')) return json(res,404,{error:'Rapor bulunamadı.'});
  res.writeHead(200,{'Content-Type':'application/octet-stream','Content-Disposition':'attachment'});
  await pipeline(createReadStream(join(folder,id)),res);
  return;
 }
 if(!owner) return json(res,403,{error:'Bu işlem yöneticiye açık.'});
 if(req.method==='PUT'&&action==='upload'){
  const name=decodeURIComponent(req.headers['x-report-name']||'');
  if(!/\.(xlsx|csv)$/i.test(name)||name.length>255) return json(res,400,{error:'Excel veya CSV dosyası seçin.'});
  const key=randomUUID(), temp=join(folder,key+'.tmp');
  let size=0;
  const limit=new Transform({transform(chunk,_,done){
   size+=chunk.length;
   done(size>100*1024*1024?Error('Dosya 100 MB sınırını aşıyor.'):null,chunk);
  }});
  try{
   await pipeline(req,limit,createWriteStream(temp,{flags:'wx'}));
   if(!size) throw Error('Dosya boş.');
   renameSync(temp,join(folder,key));
   db.exec('BEGIN');
   try{
    db.prepare('INSERT INTO reports VALUES (?,?,?,?)').run(key,source,name,Date.now());
    select.run(source,key);
    db.exec('COMMIT');
   }catch(error){db.exec('ROLLBACK');unlinkSync(join(folder,key));throw error;}
  }finally{
   try{unlinkSync(temp);}catch(error){if(error.code!=='ENOENT') throw error;}
  }
  return json(res,201,{id:key});
 }
 if(req.method==='PUT'&&action==='selection'){
  const {id}=await body(req);
  if(id==='') removeSelection.run(source);
  else if(typeof id==='string'&&report(source,id)) select.run(source,id);
  else return json(res,404,{error:'Rapor bulunamadı.'});
  return json(res,200,{ok:true});
 }
 if(req.method==='DELETE'&&action==='file'&&report(source,id??'')){
  db.exec('BEGIN');
  try{
   db.prepare('DELETE FROM selected WHERE source=? AND id=?').run(source,id);
   db.prepare('DELETE FROM reports WHERE source=? AND id=?').run(source,id);
   db.exec('COMMIT');
  }catch(error){db.exec('ROLLBACK');throw error;}
  try{unlinkSync(join(folder,id));}catch(error){if(error.code!=='ENOENT') console.error('Arşiv dosyası silinemedi:',error.code);}
  return json(res,200,{ok:true});
 }
 return json(res,404,{error:'İşlem bulunamadı.'});
}
createServer(async(req,res)=>{
 res.setHeader('Cache-Control','no-store');
 res.setHeader('X-Content-Type-Options','nosniff');
 res.setHeader('X-Frame-Options','DENY');
 const path=new URL(req.url,'http://localhost').pathname;
 try{
  if(req.method==='GET'&&path==='/health') return json(res,200,{ok:true});
  if(req.method==='GET'&&path==='/'){
   res.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});
   return res.end(html);
  }
  await api(req,res,path);
 }catch(error){
  if(!res.headersSent&&!res.destroyed) json(res,400,{error:'Arşiv isteği tamamlanamadı.'});
  else if(!res.destroyed) res.destroy();
  console.error('Arşiv isteği:',error.name,error.code||'');
 }
}).listen(Number(PORT),'0.0.0.0');
