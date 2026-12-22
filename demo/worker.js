// Runs SQL over the sample Parquet files, off the page's main thread.
//
// It follows the same steps as Superstore's read gateway: resolve the table
// version to a list of files, plan the query to learn which columns it needs,
// decode only those columns, then run the query in DuckDB.
import * as duckdb from "duckdb-blocking";
import * as arrow from "apache-arrow";
import { parquetMetadata, parquetRead } from "hyparquet";
import { decompress as unzstd } from "fzstd";

const COLS = { ts: "TIMESTAMP", sym: "VARCHAR", trade_id: "BIGINT", px: "DOUBLE", qty: "BIGINT", side: "VARCHAR" };
const VERSIONS = {
  1: ["trades-1.parquet"],
  2: ["trades-1.parquet", "trades-2.parquet"],
  3: ["trades-1.parquet", "trades-2.parquet", "trades-3.parquet"],
  4: ["trades-merged.parquet"],
};
const names = Object.keys(COLS);
const compressors = { ZSTD: (input, size) => unzstd(input, new Uint8Array(size)) };

let conn, db, booting;
const files = new Map();

// The page does the downloading and hands the bytes over, because some hosts
// refuse requests that come from a worker.
const wanted = new Map();
function download(path) {
  return new Promise((resolve, reject) => {
    wanted.set(path, { resolve, reject });
    self.postMessage({ type: "fetch", path });
  });
}

// The engine is stored gzipped. Some hosts unpack .gz files on the way, so
// look at the first bytes.
async function openEngine() {
  const bytes = new Uint8Array(await download("engine/duckdb-eh.wasm.gz"));
  const gzipped = bytes[0] === 0x1f && bytes[1] === 0x8b;
  const body = new Blob([bytes]).stream();
  return new Response(gzipped ? body.pipeThrough(new DecompressionStream("gzip")) : body, { headers: { "Content-Type": "application/wasm" } });
}

async function boot() {
  const engine = await openEngine();
  // DuckDB fetches its own module by address; answer that one request.
  const url = new URL("duckdb-eh.wasm", self.location.href).href;
  const realFetch = self.fetch;
  self.fetch = async () => { self.fetch = realFetch; return engine; };
  db = await duckdb.createDuckDB({ mvp: { mainModule: url }, eh: { mainModule: url } }, new duckdb.VoidLogger(), duckdb.BROWSER_RUNTIME);
  await db.instantiate();
  db.open({});
  conn = db.connect();
  conn.query("CREATE SCHEMA shadow");
  conn.query(`CREATE TABLE shadow.base (${names.map((n) => `t1__${n} ${COLS[n]}`).join(", ")})`);
  conn.query(`CREATE VIEW shadow.trades AS SELECT ${names.map((n) => `t1__${n} AS ${n}`).join(", ")} FROM shadow.base`);
}

async function open(name) {
  if (!files.has(name)) {
    const buf = await download("data/" + name);
    files.set(name, { buf, meta: parquetMetadata(buf) });
  }
  return files.get(name);
}

// Ask the optimizer which columns the query touches. The shadow table is
// empty, so statistics are switched off to stop it planning the scan away.
function columnsRead(sql) {
  conn.query("SET schema = 'shadow'");
  conn.query("SET disabled_optimizers = 'statistics_propagation,empty_result_pullup'");
  try {
    const plan = conn.query("EXPLAIN (FORMAT json) " + sql).toArray()[0].toJSON().explain_value;
    const used = new Set([...plan.matchAll(/\bt1__([a-z_]+)\b/g)].map((m) => m[1]));
    return names.filter((n) => used.has(n));
  } finally {
    conn.query("RESET disabled_optimizers");
    conn.query("SET schema = 'main'");
  }
}

function arrowColumn(name, values) {
  if (name === "ts") return arrow.vectorFromArray(values, new arrow.TimestampMicrosecond());
  if (COLS[name] === "BIGINT") return arrow.makeVector(BigInt64Array.from(values, BigInt));
  if (COLS[name] === "DOUBLE") return arrow.makeVector(Float64Array.from(values));
  return arrow.vectorFromArray(values, new arrow.Utf8());
}

const show = (v) => {
  if (v == null) return null;
  if (typeof v === "bigint") return v.toString();
  if (typeof v === "number") return Number.isInteger(v) ? v : Math.round(v * 1e4) / 1e4;
  return typeof v === "object" ? String(v) : v;
};

async function run(sql, version) {
  sql = sql.trim().replace(/;\s*$/, "");
  if (!/^(select|with|from)\b/i.test(sql)) throw new Error("The read gateway only accepts a single SELECT.");
  if (sql.includes(";")) throw new Error("One statement at a time, please.");

  const cols = columnsRead(sql);
  const parts = Object.fromEntries(cols.map((c) => [c, []]));
  let rows = 0, bytesRead = 0, bytesTotal = 0;
  for (const name of VERSIONS[version]) {
    const { buf, meta } = await open(name);
    rows += Number(meta.num_rows);
    for (const g of meta.row_groups) for (const c of g.columns) {
      const size = Number(c.meta_data.total_compressed_size);
      bytesTotal += size;
      if (cols.includes(c.meta_data.path_in_schema[0])) bytesRead += size;
    }
    if (cols.length) await parquetRead({
      file: buf, metadata: meta, columns: cols, compressors,
      parsers: { timestampFromMicroseconds: (us) => Number(us) / 1000 },
      onChunk: ({ columnName, columnData }) => { for (const v of columnData) parts[columnName].push(v); },
    });
  }

  conn.query("DROP VIEW IF EXISTS trades; DROP TABLE IF EXISTS loaded;");
  if (cols.length) {
    const table = new arrow.Table(Object.fromEntries(cols.map((c) => [c, arrowColumn(c, parts[c])])));
    conn.insertArrowTable(table, { name: "loaded" });
  } else {
    conn.query(`CREATE TABLE loaded AS SELECT range AS n FROM range(${rows})`);
  }
  conn.query(`CREATE VIEW trades AS SELECT ${names.map((n) => (cols.includes(n) ? n : `NULL::${COLS[n]} AS ${n}`)).join(", ")} FROM loaded`);

  const started = performance.now();
  const out = conn.query(sql);
  const ms = performance.now() - started;
  const fields = out.schema.fields;
  const body = [];
  for (let i = 0; i < Math.min(out.numRows, 200); i++) {
    const row = out.get(i);
    body.push(fields.map((f, k) => {
      const v = row[f.name];
      if (v == null) return null;
      if (arrow.DataType.isDate(f.type)) return new Date(Number(v)).toISOString().slice(0, 10);
      if (arrow.DataType.isTimestamp(f.type)) return new Date(Number(v)).toISOString().replace("T", " ").replace(/\.?0*Z$/, "").replace(/ 00:00$/, "");
      if (arrow.DataType.isDecimal(f.type)) return Number(v) / 10 ** f.type.scale;
      return show(v);
    }));
  }
  return { header: fields.map((f) => f.name), rows: body, total: out.numRows, cols, files: VERSIONS[version], scanned: rows, bytesRead, bytesTotal, ms };
}

self.onmessage = async ({ data }) => {
  if (data.type === "file") {
    const { resolve, reject } = wanted.get(data.path);
    wanted.delete(data.path);
    return data.buf ? resolve(data.buf) : reject(new Error(`Could not download ${data.path}`));
  }
  try {
    await (booting ??= boot());
  } catch (e) {
    self.postMessage({ type: "boot-error", id: data.id, message: String(e.message || e) });
    return;
  }
  try {
    self.postMessage({ type: "result", id: data.id, version: data.version, result: await run(data.sql, data.version) });
  } catch (e) {
    self.postMessage({ type: "error", id: data.id, message: String(e.message || e).split("\n\n")[0] });
  }
};
