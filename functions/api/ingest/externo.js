// Cloudflare Pages Function - REPORT /api/ingest/externo
// D1 binding: DB | Secret: TOKEN_KNIME
// Supports chunk, commit_all, status; legacy commit is intentionally disabled.
const DATASETS = ['agenda', 'cidades', 'prd'];
const DATASET_SET = new Set(DATASETS);
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAX_BODY = 450000;
const MAX_ROWS = 40;
const reply = (data, status = 200) => Response.json(data, {status, headers: {'Cache-Control':'no-store','X-Content-Type-Options':'nosniff'}});
const validInt = (n, min = 0) => Number.isSafeInteger(n) && n >= min;
const isRecord = x => x !== null && typeof x === 'object' && !Array.isArray(x);
const validLoad = x => typeof x === 'string' && UUID.test(x);

async function authenticated(request, secret) {
  const header = request.headers.get('Authorization') || '';
  const expected = 'Bearer ' + secret;
  const encoder = new TextEncoder();
  const [a, b] = await Promise.all([
    crypto.subtle.digest('SHA-256', encoder.encode(header)),
    crypto.subtle.digest('SHA-256', encoder.encode(expected))
  ]);
  const av = new Uint8Array(a), bv = new Uint8Array(b);
  let difference = 0;
  for (let i=0;i<av.length;i++) difference |= av[i] ^ bv[i];
  return difference === 0;
}

function validateRow(dataset, row) {
  if (!isRecord(row)) return false;
  if (dataset === 'agenda') {
    return row.NR_CONTRATO !== null && row.NR_CONTRATO !== undefined &&
      Array.isArray(row.ORDENS) && row.ORDENS.length > 0 &&
      row.ORDENS.every(o => isRecord(o) && o.NR_ORDEM_SERVICO !== null && o.NR_ORDEM_SERVICO !== undefined);
  }
  if (dataset === 'prd') return ['DSC_PRODUTO','DSC_MEIO_FISICO_ATUAL','DSC_TIPO_PRODUTO_ATUAL'].every(k => Object.hasOwn(row,k));
  return ['NM_GRUPO','UF','NM_CLUSTER','NM_SUBCLUSTER','NM_CIDADE','NM_MUNICIPIO','CD_IBGE','CD_OPERADORA','CD_WO','DSC_SEGMENTACAO','COD_BASE','NM_SEGMENTO_MUNICIPIO','SIGLA'].every(k => Object.hasOwn(row,k));
}

async function countLoad(db, dataset, loadId) {
  return db.prepare('SELECT COUNT(*) AS n, MIN(row_index) AS lo, MAX(row_index) AS hi FROM dataset_rows WHERE dataset=? AND load_id=?')
    .bind(dataset, loadId).first();
}

export async function onRequestPost({request, env}) {
  if (!env.DB || !env.TOKEN_KNIME) return reply({ok:false,error:'Configuracao incompleta'},503);
  if (!(await authenticated(request, env.TOKEN_KNIME))) return reply({ok:false,error:'Nao autorizado'},401);
  let raw;
  try {
    raw = await request.text();
  } catch { return reply({ok:false,error:'Falha na leitura do corpo'},400); }
  if (new TextEncoder().encode(raw).byteLength > MAX_BODY) return reply({ok:false,error:'Payload muito grande'},413);
  let x;
  try { x = JSON.parse(raw); } catch { return reply({ok:false,error:'JSON invalido'},400); }
  if (!isRecord(x)) return reply({ok:false,error:'JSON invalido'},400);
  try {
    if (x.action === 'chunk') {
      if (!DATASET_SET.has(x.dataset) || !validLoad(x.load_id)) return reply({ok:false,error:'Dataset ou carga invalida'},400);
      if (!Array.isArray(x.rows) || x.rows.length < 1 || x.rows.length > MAX_ROWS ||
          !validInt(x.offset) || !validInt(x.total,1) || x.offset + x.rows.length > x.total ||
          !x.rows.every(r => validateRow(x.dataset,r))) return reply({ok:false,error:'Lote invalido'},400);
      const active = await env.DB.prepare('SELECT load_id FROM active_datasets WHERE dataset=?').bind(x.dataset).first();
      if (active?.load_id === x.load_id) return reply({ok:false,error:'Carga ja ativa'},409);
      const statements = x.rows.map((r,i) => env.DB.prepare(
        'INSERT INTO dataset_rows(dataset,load_id,row_index,payload) VALUES(?,?,?,?) ON CONFLICT(dataset,load_id,row_index) DO UPDATE SET payload=excluded.payload'
      ).bind(x.dataset,x.load_id,x.offset+i,JSON.stringify(r)));
      await env.DB.batch(statements);
      return reply({ok:true,accepted:x.rows.length,offset:x.offset});
    }
    if (x.action === 'status') {
      const rows = await env.DB.prepare('SELECT dataset,load_id,row_count,activated_at FROM active_datasets ORDER BY dataset').all();
      return reply({ok:true,active:rows.results});
    }
    if (x.action === 'commit') {
      return reply({ok:false,error:'Commit individual desativado. Atualize o KNIME para action=commit_all.'},409);
    }
    if (x.action === 'commit_all') {
      if (!Array.isArray(x.loads) || x.loads.length !== 3) return reply({ok:false,error:'Informe exatamente as tres bases'},400);
      const byName = new Map();
      for (const entry of x.loads) {
        if (!isRecord(entry) || !DATASET_SET.has(entry.dataset) || !validLoad(entry.load_id) ||
            !validInt(entry.total,1) || byName.has(entry.dataset)) return reply({ok:false,error:'Manifesto invalido'},400);
        byName.set(entry.dataset,entry);
      }
      if (byName.size !== 3) return reply({ok:false,error:'Manifesto incompleto'},400);
      for (const dataset of DATASETS) {
        const e = byName.get(dataset);
        const c = await countLoad(env.DB,dataset,e.load_id);
        if (c.n !== e.total || c.lo !== 0 || c.hi !== e.total-1) return reply({ok:false,error:'Carga incompleta',dataset,received:c.n},409);
      }
      // D1 batch executes as a transaction. SQL guards recheck each load in the transaction.
      // If a load is missing, NOT NULL constraint aborts the batch and rolls back all changes.
      const statements = DATASETS.map(dataset => {
        const e = byName.get(dataset);
        return env.DB.prepare(`INSERT INTO active_datasets(dataset,load_id,row_count,activated_at)
          VALUES (?, (SELECT CASE WHEN COUNT(*)=? AND MIN(row_index)=0 AND MAX(row_index)=?-1 THEN ? ELSE NULL END
                     FROM dataset_rows WHERE dataset=? AND load_id=?), ?, CURRENT_TIMESTAMP)
          ON CONFLICT(dataset) DO UPDATE SET load_id=excluded.load_id,row_count=excluded.row_count,activated_at=excluded.activated_at`)
          .bind(dataset,e.total,e.total,e.load_id,dataset,e.load_id,e.total);
      });
      await env.DB.batch(statements);
      return reply({ok:true,activated:DATASETS.map(dataset => ({dataset,load_id:byName.get(dataset).load_id,active_rows:byName.get(dataset).total}))});
    }
    return reply({ok:false,error:'Acao invalida'},400);
  } catch (error) {
    console.error('REPORT D1 ingest:', error?.message);
    return reply({ok:false,error:'Falha na operacao D1'},500);
  }
}
