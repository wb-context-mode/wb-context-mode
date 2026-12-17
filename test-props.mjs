#!/usr/bin/env node
/**
 * wb-context-mode 属性测试（零外部依赖 · 确定性种子 20261218）
 * 用法: node test-props.mjs [server.mjs 路径]
 * 每条性质在随机输入上验证一个隐式不变量；失败时打印反例。
 */
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import http from 'node:http';

const here = dirname(fileURLToPath(import.meta.url));
const serverPath = process.argv[2] ? resolve(process.argv[2]) : join(here, 'server.mjs');
const tmp = mkdtempSync(join(tmpdir(), 'wbctx-props-'));
const dbPath = join(tmp, 'props.db');
const wsMain = join(tmp, 'ws-main');
mkdirSync(wsMain, { recursive: true });

function makeRng(seed) { let a = seed >>> 0; return () => { a |= 0; a = a + 0x6D2B79F5 | 0; let t = Math.imul(a ^ a >>> 15, 1 | a); t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t; return ((t ^ t >>> 14) >>> 0) / 4294967296; }; }
const rand = makeRng(20261218);
const ri = (lo, hi) => lo + Math.floor(rand() * (hi - lo + 1));
const pick = arr => arr[ri(0, arr.length - 1)];

async function startServer(env = {}) {
  const child = spawn(process.execPath, [serverPath], { env: { ...process.env, WBCTX_DB: dbPath, CODEBUDDY_PROJECT_DIR: wsMain, ...env }, stdio: ['pipe', 'pipe', 'pipe'] });
  let stderr = '';
  child.stderr.on('data', d => { stderr += d; });
  let nextId = 1;
  const pending = new Map();
  createInterface({ input: child.stdout }).on('line', line => {
    if (!line.trim()) return;
    let m; try { m = JSON.parse(line); } catch { return; }
    if (m.id != null && pending.has(m.id)) { pending.get(m.id)(m); pending.delete(m.id); }
  });
  const proto = {
    rpc(method, params) {
      const id = nextId++;
      return new Promise((res, rej) => {
        const timer = setTimeout(() => rej(new Error('rpc timeout ' + method)), 60000);
        pending.set(id, m => { clearTimeout(timer); res(m); });
        child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
      });
    },
    async tool(name, args) {
      const r = await proto.rpc('tools/call', { name, arguments: args });
      if (r.error) return { text: 'RPC ERROR ' + JSON.stringify(r.error), isError: true };
      return { text: r.result?.content?.[0]?.text ?? '', isError: !!r.result?.isError };
    },
    close() { try { child.kill(); } catch {} },
    get stderr() { return stderr; },
  };
  await proto.rpc('initialize', { protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'props', version: '1' } });
  child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n');
  return proto;
}

const results = [];
async function prop(name, fn) {
  try { await fn(); results.push({ name, pass: true }); console.log('PASS  ' + name); }
  catch (e) { results.push({ name, pass: false }); console.log('FAIL  ' + name + ' :: ' + String(e && e.message || e).slice(0, 500)); }
}
function assert(cond, msg) { if (!cond) throw new Error(msg || 'assertion failed'); }
const sidOf = t => (t.match(/session=(ses_[a-z0-9]+)/) || [])[1] || null;
function parseRead(text) {
  const out = [];
  for (const l of text.split('\n')) { const m = l.match(/^(\d+): ([\s\S]*)$/); if (m) out.push([+m[1], m[2]]); }
  return out;
}
const jsPrint = lines => 'const L = ' + JSON.stringify(lines) + '; console.log(L.join("\\n"));';

const srv = await startServer();

// P1: wb_read 窗口与原始行号/内容逐行等价（随机行、随机窗口，含块边界与空行）
await prop('P1 read window equivalence (random lines/offsets across chunk boundaries)', async () => {
  const chars = Array.from('abcXYZ0123 中文测试<>&"\\\'/|%_-.😀');
  const randStr = () => Array.from({ length: ri(0, 45) }, () => chars[ri(0, chars.length - 1)]).join('');
  const lines = Array.from({ length: ri(95, 165) }, randStr);
  lines[0] = 'FIRST_LINE_OK'; lines[lines.length - 1] = 'LAST_LINE_OK';
  const markerIdx = ri(40, 80); lines[markerIdx] = 'MID_MARKER_' + ri(1000, 9999);
  const ex = await srv.tool('wb_execute', { language: 'javascript', code: jsPrint(lines), label: 'p1' });
  const sid = sidOf(ex.text); assert(sid, 'no sid: ' + ex.text.slice(0, 120));
  const wins = [[1, 1], [1, 400], [39, 5], [40, 1], [41, 39], [lines.length - 3, 10], [Math.max(1, markerIdx - 2), 5]];
  for (let k = 0; k < 8; k++) wins.push([ri(1, lines.length), ri(1, 60)]);
  for (const [offset, limit] of wins) {
    const r = await srv.tool('wb_read', { session_id: sid, offset, limit });
    const got = parseRead(r.text);
    const expect = lines.slice(offset - 1, offset - 1 + limit);
    assert(got.length === expect.length, `offset=${offset} limit=${limit} got ${got.length} lines want ${expect.length}\n${r.text.slice(0, 200)}`);
    for (let i = 0; i < got.length; i++) assert(got[i][0] === offset + i && got[i][1] === expect[i], `mismatch at ${offset + i}: ${JSON.stringify(got[i])} vs ${JSON.stringify(expect[i])}`);
  }
  const s = await srv.tool('wb_search', { query: lines[markerIdx] });
  assert(s.text.includes(sid) && s.text.includes(lines[markerIdx]), 'search marker failed');
});

// P2: 大回复受 capReply 约束；顺着「下一段」提示可无损读完全部行
await prop('P2 reply cap + next-page chase reconstructs all lines', async () => {
  const lines = Array.from({ length: 230 }, (_, i) => 'LINE_' + String(i + 1).padStart(4, '0') + ' ' + 'x'.repeat(180));
  const ex = await srv.tool('wb_execute', { language: 'javascript', code: jsPrint(lines), label: 'p2' });
  const sid = sidOf(ex.text); assert(sid, 'no sid');
  const got = []; let offset = 1, pages = 0;
  while (offset <= lines.length) {
    const r = await srv.tool('wb_read', { session_id: sid, offset, limit: 400 });
    assert(r.text.length <= 12150, 'reply too long: ' + r.text.length);
    const rows = parseRead(r.text); assert(rows.length > 0, 'empty page at ' + offset);
    for (const [ln, txt] of rows) got.push([ln, txt]);
    pages++;
    const m = r.text.match(/下一段: wb_read\(.*?offset=(\d+), limit=\d+\)/);
    if (!m) break;
    offset = +m[1]; assert(offset > rows[rows.length - 1][0], 'offset did not advance');
  }
  assert(got.length === lines.length, `got ${got.length} want ${lines.length} in ${pages} pages`);
  for (let i = 0; i < got.length; i++) assert(got[i][0] === i + 1 && got[i][1] === lines[i], 'line mismatch at ' + (i + 1));
  assert(pages >= 2, 'expected multiple pages, got ' + pages);
});

// P3: 搜索「空格分隔=AND」语义在 FTS 路径与 LIKE 回退路径一致（含短词触发 LIKE）
await prop('P3 AND semantics identical in FTS and LIKE fallback paths', async () => {
  const A = 'ALPHA' + ri(10000, 99999), B = 'BETA' + ri(10000, 99999);
  const lines = Array.from({ length: 12 }, (_, i) => 'filler line ' + i + ' ' + 'y'.repeat(30));
  lines[1] = 'shortprefix qq ok';
  lines[2] = A + ' appears here';
  lines[10] = B + ' appears there';
  const ex = await srv.tool('wb_execute', { language: 'javascript', code: jsPrint(lines), label: 'p3' });
  const sid = sidOf(ex.text); assert(sid, 'no sid');
  const h1 = await srv.tool('wb_search', { query: A + ' ' + B });
  assert(h1.text.includes(sid), 'FTS AND should hit: ' + h1.text.slice(0, 250));
  const h2 = await srv.tool('wb_search', { query: 'qq ' + B });
  assert(h2.text.includes(sid), 'LIKE AND (short term) should hit: ' + h2.text.slice(0, 250));
  const h3 = await srv.tool('wb_search', { query: 'qz ' + B });
  assert(!h3.text.includes(sid) && /0 条匹配/.test(h3.text), 'absent term must not match: ' + h3.text.slice(0, 250));
  const h4 = await srv.tool('wb_search', { query: A.slice(0, 2) + ' ' + B });
  assert(h4.text.includes(sid), 'LIKE AND (2-char prefix) should hit: ' + h4.text.slice(0, 250));
});

// P4: LIKE 回退按字面匹配，%、_、\ 不作通配符（短词强制走 LIKE 路径）
await prop('P4 LIKE fallback treats %, _, backslash literally', async () => {
  const n = ri(100, 999), W1 = 'T' + n + '%_Z', W2 = 'B' + n + '\\Z';
  const s1 = await srv.tool('wb_execute', { language: 'javascript', code: jsPrint(['p ' + W1 + ' es', 'p ' + W2 + ' es']), label: 'p4-literal' });
  const s2 = await srv.tool('wb_execute', { language: 'javascript', code: jsPrint(['p T' + n + 'XZ es', 'p B' + n + 'Z es']), label: 'p4-decoy' });
  const id1 = sidOf(s1.text), id2 = sidOf(s2.text); assert(id1 && id2, 'no sids');
  for (const W of [W1, W2]) {
    const r = await srv.tool('wb_search', { query: 'es ' + W });
    assert(r.text.includes(id1), 'literal token should hit s1: ' + r.text.slice(0, 300));
    assert(!r.text.includes(id2), 'wildcard-shaped text must not match literal query: ' + r.text.slice(0, 300));
  }
});

// P5: HTML 实体单趟解码；fetch 报告行数与 wb_read 总行数一致
await prop('P5 entities decode once + fetch line count matches read total', async () => {
  const title = '属性测试页_' + ri(100, 999);
  const html = '<html><head><title>' + title + '</title></head><body>'
    + '<p>实体：&amp;lt;b&amp;gt; 与 &amp;amp; 与 A&amp;B</p>'
    + Array.from({ length: 26 }, (_, i) => '<p>段落 ' + (i + 1) + ' FETCH_MARK_' + i + '</p>').join('\n')
    + '</body></html>';
  const srvHttp = http.createServer((q, s) => { s.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }); s.end(html); });
  await new Promise(r => srvHttp.listen(0, '127.0.0.1', r));
  try {
    const fe = await srv.tool('wb_fetch', { url: `http://127.0.0.1:${srvHttp.address().port}/p.html` });
    const sid = sidOf(fe.text); assert(sid, 'no sid');
    const mN = fe.text.match(/\/ (\d+) 行/); assert(mN, 'no line count in fetch reply: ' + fe.text.slice(0, 200));
    const reported = +mN[1];
    const rd = await srv.tool('wb_read', { session_id: sid, stream: 'content', offset: 1, limit: 400 });
    const mT = rd.text.match(/共 (\d+) 行/); assert(mT, 'no total in read reply');
    assert(+mT[1] === reported, `fetch says ${reported} lines, read says ${mT[1]}`);
    const rows = parseRead(rd.text);
    assert(rows.length === reported, `read returned ${rows.length} rows, total ${reported}`);
    for (let i = 0; i < rows.length; i++) assert(rows[i][0] === i + 1, 'non-sequential lines');
    const all = rows.map(r => r[1]).join('\n');
    assert(all.includes('实体：&lt;b&gt; 与 &amp; 与 A&B'), 'single-pass entities broken: ' + all.slice(0, 220));
    assert(!all.includes('实体：<b>'), 'double-decoded entity detected');
    assert(all.includes(title), 'title body missing');
    const last = await srv.tool('wb_read', { session_id: sid, stream: 'content', offset: reported, limit: 5 });
    assert(parseRead(last.text).length === 1, 'last line read mismatch');
    const s = await srv.tool('wb_search', { query: 'FETCH_MARK_17' });
    assert(s.text.includes(sid), 'fetch body not searchable');
  } finally { srvHttp.close(); }
});

// P6: wb_batch 头部「完成条数」= 输入命令数，成功+失败=完成；空 code 计失败；session id 唯一
await prop('P6 batch accounting totals match command count', async () => {
  const bt = await srv.tool('wb_batch', { commands: [
    { language: 'javascript', code: 'console.log("ok1")' },
    { language: 'javascript', code: 'console.log("ok2")' },
    { code: '   ' },
    { language: 'javascript', code: 'process.exit(4)' },
    { language: 'javascript', code: 'console.log("ok3")' },
  ] });
  const m = bt.text.match(/wb_batch · (\d+) 条完成（成功 (\d+) \/ 失败 (\d+)）/);
  assert(m, 'bad header: ' + bt.text.slice(0, 120));
  assert(+m[1] === 5 && +m[2] === 3 && +m[3] === 2, 'counts wrong: ' + m[0]);
  for (const i of [1, 2, 3, 4, 5]) assert(bt.text.includes('[' + i + '] '), 'missing row ' + i);
  const sids = [...bt.text.matchAll(/session=(ses_[a-z0-9]+)/g)].map(x => x[1]);
  assert(sids.length === 4 && new Set(sids).size === 4, 'expected 4 unique session ids, got ' + sids.length);
});

// P7: 没有产生输出/启动失败时，回包不得声称「全文已入 FTS5 索引」
await prop('P7 reply index-claim matches what was actually stored', async () => {
  const empty = await srv.tool('wb_execute', { language: 'javascript', code: '// nothing printed here', label: 'p7-empty' });
  assert(/exit=0/.test(empty.text), 'empty run should exit=0: ' + empty.text.slice(0, 150));
  assert(empty.text.includes('无输出（未写入索引）'), 'missing no-output marker: ' + empty.text.slice(0, 200));
  assert(!empty.text.includes('全文已入 FTS5 索引'), 'claimed indexed despite no output');
  const bad = await srv.tool('wb_execute', { language: 'ruby', code: 'puts 1', label: 'p7-badlang' });
  assert(bad.text.includes('不支持的语言'), 'missing unsupported-language error: ' + bad.text.slice(0, 200));
  assert(!bad.text.includes('全文已入 FTS5 索引'), 'claimed indexed for failed run');
});

// P8: wb_index max_files 上限：索引数 == min(文件数, 上限)，超限必须有标记，索引内容可读
await prop('P8 wb_index respects max_files cap and flags overflow', async () => {
  const dir = join(tmp, 'idxdir'); mkdirSync(dir, { recursive: true });
  for (let i = 0; i < 30; i++) writeFileSync(join(dir, 'f' + String(i).padStart(2, '0') + '.txt'), 'INDEX_CAP_FILE_' + i + ' 内容\nline2', 'utf8');
  const ix = await srv.tool('wb_index', { paths: [dir], max_files: 12 });
  assert(/已索引 12 个文件/.test(ix.text), 'cap not applied: ' + ix.text.slice(0, 200));
  assert(ix.text.includes('已达文件数上限'), 'overflow flag missing: ' + ix.text.slice(0, 300));
  const sids = [...ix.text.matchAll(/session=(ses_[a-z0-9]+)/g)].map(x => x[1]);
  assert(sids.length === 12 && new Set(sids).size === 12, 'expected 12 listed sessions, got ' + sids.length);
  for (const sid of sids) {
    const r = await srv.tool('wb_read', { session_id: sid, stream: 'content', offset: 1, limit: 2 });
    assert(/INDEX_CAP_FILE_\d+/.test(r.text), 'indexed file unreadable: ' + r.text.slice(0, 120));
  }
  const small = await srv.tool('wb_index', { paths: [join(dir, 'f00.txt'), join(dir, 'f01.txt')] });
  assert(/已索引 2 个文件/.test(small.text) && !small.text.includes('已达文件数上限'), 'small index should not flag cap');
});

// P9: wb_purge 非法 scope 必须报错且不删任何数据；合法 session 清理恰好删 1 个
await prop('P9 purge rejects invalid scope without deleting; valid session purge exact', async () => {
  const before = +(await srv.tool('wb_stats', {})).text.match(/sessions (\d+)/)[1];
  const bad = await srv.tool('wb_purge', { scope: 'workspce' });
  assert(bad.text.includes('[wb-context 错误]'), 'invalid scope should error: ' + bad.text.slice(0, 150));
  const mid = +(await srv.tool('wb_stats', {})).text.match(/sessions (\d+)/)[1];
  assert(mid === before, `invalid scope changed sessions ${before} -> ${mid}`);
  const ex = await srv.tool('wb_execute', { language: 'javascript', code: 'console.log("P9_TEMP")', label: 'p9' });
  const sid = sidOf(ex.text); assert(sid, 'no sid');
  const afterEx = +(await srv.tool('wb_stats', {})).text.match(/sessions (\d+)/)[1];
  const pg = await srv.tool('wb_purge', { scope: 'session', session_id: sid });
  assert(/删除 1 个 session/.test(pg.text), 'expected delete 1: ' + pg.text);
  const afterPg = +(await srv.tool('wb_stats', {})).text.match(/sessions (\d+)/)[1];
  assert(afterPg === afterEx - 1, `stats ${afterEx} -> ${afterPg}`);
  const rd = await srv.tool('wb_read', { session_id: sid });
  assert(/找不到 session/.test(rd.text), 'purged session still readable');
});

// P10: workspace 隔离：A 会话在 B 不可见；purge workspace 只清自己的
await prop('P10 workspace isolation for search and purge', async () => {
  const wsA = join(tmp, 'ws-A'), wsB = join(tmp, 'ws-B');
  mkdirSync(wsA, { recursive: true }); mkdirSync(wsB, { recursive: true });
  const a = await startServer({ CODEBUDDY_PROJECT_DIR: wsA }), b = await startServer({ CODEBUDDY_PROJECT_DIR: wsB });
  try {
    const ma = 'WS_A_ONLY_' + ri(1000, 9999), mb = 'WS_B_ONLY_' + ri(1000, 9999);
    const ea = await a.tool('wb_execute', { language: 'javascript', code: 'console.log("' + ma + '")' });
    const sa = sidOf(ea.text); assert(sa, 'no sid A');
    const eb = await b.tool('wb_execute', { language: 'javascript', code: 'console.log("' + mb + '")' });
    const sb = sidOf(eb.text); assert(sb, 'no sid B');
    const aS = await a.tool('wb_search', { query: ma }); assert(aS.text.includes(sa), 'A cannot find own');
    const bS = await b.tool('wb_search', { query: ma }); assert(/0 条匹配/.test(bS.text) && !bS.text.includes(sa), 'B leaked A: ' + bS.text.slice(0, 200));
    const aS2 = await a.tool('wb_search', { query: mb }); assert(/0 条匹配/.test(aS2.text), 'A leaked B');
    const allS = await b.tool('wb_search', { query: ma, all_workspaces: true });
    assert(allS.text.includes(sa), 'all_workspaces should find A from B');
    const pgB = await b.tool('wb_purge', { scope: 'workspace' });
    assert(/删除 1 个 session/.test(pgB.text), 'B purge count wrong: ' + pgB.text);
    const aAfter = await a.tool('wb_search', { query: ma });
    assert(aAfter.text.includes(sa), 'A session lost after B purge');
  } finally { a.close(); b.close(); }
});

// P11: WorkBuddy 子进程 PATH 没有 bash 时，shell 回退 cmd.exe 仍可用（中文/退出码/非零码）
await prop('P11 shell falls back to cmd.exe when bash is absent from PATH', async () => {
  const fb = await startServer({ PATH: 'C:\\Windows\\System32', ComSpec: 'C:\\Windows\\System32\\cmd.exe', SystemRoot: process.env.SystemRoot || 'C:\\Windows' });
  try {
    const doc = await fb.tool('wb_doctor', {});
    assert(/bash: 不可用/.test(doc.text) && /回退/.test(doc.text) && /cmd\.exe/.test(doc.text), 'doctor missing fallback note: ' + doc.text.slice(0, 400));
    const ok = await fb.tool('wb_execute', { language: 'shell', code: 'echo fallback-ok', label: 'p11-ok' });
    assert(/exit=0/.test(ok.text) && ok.text.includes('fallback-ok'), 'fallback echo failed: ' + ok.text.slice(0, 250));
    const zh = await fb.tool('wb_execute', { language: 'shell', code: 'echo 中文回退-ok', label: 'p11-zh' });
    assert(/exit=0/.test(zh.text) && zh.text.includes('中文回退-ok'), 'cmd Chinese output decode failed: ' + zh.text.slice(0, 250));
    const nz = await fb.tool('wb_execute', { language: 'shell', code: 'echo errmsg 1>&2 & exit /b 3', label: 'p11-nz' });
    assert(/exit=3/.test(nz.text) && nz.text.includes('errmsg'), 'nonzero exit/stderr failed: ' + nz.text.slice(0, 300));
  } finally { fb.close(); }
});

srv.close();
const failed = results.filter(r => !r.pass);
console.log(`\n===== ${results.length - failed.length}/${results.length} properties PASS (server: ${serverPath}) =====`);
if (failed.length) { console.log('FAILED: ' + failed.map(f => f.name).join(' | ')); process.exitCode = 1; }
try { rmSync(tmp, { recursive: true, force: true }); } catch {}
