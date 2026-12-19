// Cloudflare Pages Function: functions/api/ingest/externo.js
// Binding D1: DB; Secret: TOKEN_KNIME
const allowed = new Set(['agenda','prd','cidades']);
const reply=(obj,status=200)=>Response.json(obj,{status,headers:{'Cache-Control':'no-store'}});
export async function onRequestPost({request,env}) {
  if (!env.DB || !env.TOKEN_KNIME) return reply({ok:false,error:'Configuracao incompleta'},503);
  const auth=request.headers.get('Authorization')||'';
  // Comparacao de token em tempo constante via WebCrypto
  const enc=new TextEncoder();
  const a=enc.encode(auth),b=enc.encode('Bearer '+env.TOKEN_KNIME);
  const ah=new Uint8Array(await crypto.subtle.digest('SHA-256',a));
  const bh=new Uint8Array(await crypto.subtle.digest('SHA-256',b));
  let diff=0;for(let i=0;i<ah.length;i++)diff|=ah[i]^bh[i];
  if(diff!==0) return reply({ok:false,error:'Nao autorizado'},401);
  if(Number(request.headers.get('content-length')||0)>800000) return reply({ok:false,error:'Payload muito grande'},413);
  let x;try{x=await request.json()}catch{return reply({ok:false,error:'JSON invalido'},400)}
  if(!allowed.has(x.dataset)||!(/^[a-f0-9-]{36}$/i.test(x.load_id||'')))return reply({ok:false,error:'Dataset ou carga invalida'},400);
  const {dataset,load_id}=x;
  try {
    if(x.action==='chunk'){
      if(!Array.isArray(x.rows)||!x.rows.length||x.rows.length>40||!Number.isSafeInteger(x.offset)||x.offset<0||!Number.isSafeInteger(x.total)||x.total<1||x.offset+x.rows.length>x.total)return reply({ok:false,error:'Lote invalido'},400);
      if(x.rows.some(r=>!r||typeof r!=='object'||Array.isArray(r)))return reply({ok:false,error:'Registro invalido'},400);
      const active=await env.DB.prepare('SELECT load_id FROM active_datasets WHERE dataset=?').bind(dataset).first();
      if(active?.load_id===load_id)return reply({ok:false,error:'Carga ja ativa'},409);
      const statements=x.rows.map((r,i)=>env.DB.prepare('INSERT INTO dataset_rows(dataset,load_id,row_index,payload) VALUES(?,?,?,?) ON CONFLICT(dataset,load_id,row_index) DO UPDATE SET payload=excluded.payload').bind(dataset,load_id,x.offset+i,JSON.stringify(r)));
      await env.DB.batch(statements);
      return reply({ok:true,accepted:x.rows.length,offset:x.offset});
    }
    if(x.action==='commit'){
      if(!Number.isSafeInteger(x.total)||x.total<1)return reply({ok:false,error:'Total invalido'},400);
      const counts=await env.DB.prepare('SELECT COUNT(*) AS n, MIN(row_index) AS lo, MAX(row_index) AS hi FROM dataset_rows WHERE dataset=? AND load_id=?').bind(dataset,load_id).first();
      if(counts.n!==x.total||counts.lo!==0||counts.hi!==x.total-1)return reply({ok:false,error:'Carga incompleta',received:counts.n},409);
      await env.DB.prepare('INSERT INTO active_datasets(dataset,load_id,row_count,activated_at) VALUES(?,?,?,CURRENT_TIMESTAMP) ON CONFLICT(dataset) DO UPDATE SET load_id=excluded.load_id,row_count=excluded.row_count,activated_at=CURRENT_TIMESTAMP').bind(dataset,load_id,x.total).run();
      return reply({ok:true,active_rows:x.total,load_id});
    }
    return reply({ok:false,error:'Acao invalida'},400);
  }catch(e){console.error('ingest failure',e?.message);return reply({ok:false,error:'Falha na gravacao D1'},500)}
}
