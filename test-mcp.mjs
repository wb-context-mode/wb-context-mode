#!/usr/bin/env node
/**
 * wb-context-mode 自检脚本：模拟 MCP 客户端（newline-delimited JSON-RPC over stdio），
 * 走完 initialize → tools/list → 全部 9 个工具 → 汇总 PASS/FAIL。
 * 运行: node test-mcp.mjs   （用 Node 24）
 */
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { mkdtempSync, writeFileSync, rmSync, mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import http from 'node:http';

const here = dirname(fileURLToPath(import.meta.url));
const serverPath = join(here, 'server.mjs');
const tmp = mkdtempSync(join(tmpdir(), 'wbctx-test-'));
const dbPath = join(tmp, 'test.db');
const wsDir = join(tmp, 'ws');
mkdirSync(wsDir, { recursive: true });

const results = [];
function check(name, cond, extra = '') {
  results.push({ name, pass: !!cond });
  console.log(`${cond ? 'PASS' : 'FAIL'}  ${name}${cond ? '' : ' :: ' + String(extra).slice(0, 400)}`);
}

const child = spawn(process.execPath, [serverPath], {
  env: { ...process.env, WBCTX_DB: dbPath, CODEBUDDY_PROJECT_DIR: wsDir },
  stdio: ['pipe', 'pipe', 'inherit'],
});
let nextId = 1;
const pending = new Map();
createInterface({ input: child.stdout }).on('line', line => {
  if (!line.trim()) return;
  let m; try { m = JSON.parse(line); } catch { console.log('NON-JSON:', line.slice(0, 200)); return; }
  if (m.id != null && pending.has(m.id)) { pending.get(m.id)(m); pending.delete(m.id); }
});
function rpc(method, params) {
  const id = nextId++;
  return new Promise((res, rej) => {
    const timer = setTimeout(() => rej(new Error('timeout waiting ' + method)), 90000);
    pending.set(id, m => { clearTimeout(timer); res(m); });
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
  });
}
async function tool(name, args) {
  const r = await rpc('tools/call', { name, arguments: args });
  if (r.error) return { text: 'RPC ERROR ' + JSON.stringify(r.error), isError: true };
  return { text: r.result?.content?.[0]?.text ?? JSON.stringify(r), isError: !!r.result?.isError };
}
const sidOf = t => (t.match(/session=(ses_[a-z0-9]+)/) || [])[1] || null;

// ---------- 1. initialize / tools/list
const init = await rpc('initialize', { protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'test-client', version: '1.0' } });
check('initialize 返回 serverInfo', init.result?.serverInfo?.name === 'wb-context-mode', JSON.stringify(init));
child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n');

const tl = await rpc('tools/list', {});
const names = (tl.result?.tools || []).map(t => t.name).sort();
check('tools/list 有 9 个 wb_* 工具', names.length === 9 && names.every(n => n.startsWith('wb_')),
  JSON.stringify(names));

// ---------- 2. doctor
const doc = await tool('wb_doctor', {});
check('wb_doctor: fts5 trigram ok', /fts5 trigram: ok/.test(doc.text), doc.text);
check('wb_doctor: 探测到 bash / python', /bash: /.test(doc.text) && /python: /.test(doc.text), doc.text);
console.log('--- doctor ---\n' + doc.text.split('\n').slice(0, 6).join('\n'));

// ---------- 3. wb_execute (javascript, 大输出被挡)
const jsCode = `
const lines = [];
for (let i = 1; i <= 3000; i++) {
  lines.push(i === 1500 ? 'ALPHA_MARKER_4242 关键日志：订单 88231 支付回调超时' : '2026-12-18 03:00:00 INFO order=' + i + ' payload=' + 'x'.repeat(80));
}
console.log(lines.join('\\n'));
`;
const ex = await tool('wb_execute', { language: 'javascript', code: jsCode, label: 'gen-3000' });
const sid1 = sidOf(ex.text);
check('wb_execute(js) 返回 session id 且 exit=0', !!sid1 && /exit=0/.test(ex.text), ex.text);
check('wb_execute 回包被压缩 (<6000 字符, 原文 3000 行)', ex.text.length < 6000, `len=${ex.text.length}`);
check('wb_execute 中段 marker 不在上下文里 (被挡住)', !ex.text.includes('ALPHA_MARKER_4242'));
check('wb_execute 回包含行数统计 (3000 行)', /3000 行/.test(ex.text), ex.text.slice(0, 300));
console.log(`--- wb_execute reply: ${ex.text.length} chars ---\n` + ex.text.split('\n').slice(0, 5).join('\n'));

// ---------- 4. wb_search (英文 marker / 中文子串)
const s1 = await tool('wb_search', { query: 'ALPHA_MARKER_4242' });
check('wb_search 英文 marker 命中', s1.text.includes(sid1) && s1.text.includes('⟦ALPHA_MARKER_4242⟧'), s1.text);
const s2 = await tool('wb_search', { query: '支付回调超时' });
check('wb_search 中文 trigram 子串命中', s2.text.includes(sid1) && s2.text.includes('支付回调超时'), s2.text);
const s3 = await tool('wb_search', { query: 'zzz_不存在_999' });
check('wb_search 无结果时不报错', /0 条匹配/.test(s3.text) && !s3.isError, s3.text);

// ---------- 5. wb_read 分段读
const rd = await tool('wb_read', { session_id: sid1, offset: 1495, limit: 10 });
check('wb_read 取回 1500 行附近内容', rd.text.includes('ALPHA_MARKER_4242') && rd.text.includes('1500:'), rd.text.slice(0, 300));
const rd2 = await tool('wb_read', { session_id: sid1, offset: 1, limit: 3 });
check('wb_read 带行号且提示下一段', /1: 2026-12-18/.test(rd2.text) && /下一段: wb_read/.test(rd2.text), rd2.text.slice(0, 300));

// ---------- 6. shell / python / 非零退出
const sh = await tool('wb_execute', { language: 'shell', code: "printf 'hello\\nworld\\n'; echo '这是中文'" });
check('wb_execute(shell) 正常', /exit=0/.test(sh.text) && /hello/.test(sh.text) && /这是中文/.test(sh.text), sh.text);
const py = await tool('wb_execute', { language: 'python', code: "for i in range(1, 501):\n    print('python-line', i, 'PY_MARKER_55' if i == 333 else '')" });
const sidPy = sidOf(py.text);
check('wb_execute(python) 正常且被索引', /exit=0/.test(py.text) && !!sidPy && /500 行/.test(py.text), py.text.slice(0, 200));
const pyS = await tool('wb_search', { query: 'PY_MARKER_55' });
check('python 输出可被 wb_search 检索', pyS.text.includes(sidPy), pyS.text);
const bad = await tool('wb_execute', { language: 'shell', code: "echo oops >&2; exit 3" });
check('wb_execute 非零退出码透传 + stderr 展示', /exit=3/.test(bad.text) && /oops/.test(bad.text), bad.text);

// ---------- 7. wb_batch
const bt = await tool('wb_batch', { commands: [
  { language: 'shell', code: 'seq 1 100', label: 'seq100' },
  { language: 'shell', code: "echo fail-msg >&2; exit 2", label: 'boom' },
  { language: 'javascript', code: "console.log('batch-js-ok')", label: 'js' },
] });
check('wb_batch 3 条执行并汇总成功/失败', /成功 2 \/ 失败 1/.test(bt.text) && /seq100/.test(bt.text) && /stderr: fail-msg/.test(bt.text), bt.text);

// ---------- 8. wb_index
writeFileSync(join(wsDir, 'notes-a.md'), '# 周报\n\n本周重点：上下文窗口优化 INDEX_MARK_A_888。\n' + '普通内容行\n'.repeat(200), 'utf8');
writeFileSync(join(wsDir, 'notes-b.txt'), Array.from({ length: 300 }, (_, i) => `b-file-line ${i + 1} INDEX_MARK_B_777`).join('\n'), 'utf8');
const ix = await tool('wb_index', { paths: [wsDir] });
check('wb_index 索引目录内 2 个文件', /已索引 2 个文件/.test(ix.text), ix.text);
const ixS = await tool('wb_search', { query: 'INDEX_MARK_A_888' });
check('索引文件内容可被 wb_search 检索', /INDEX_MARK_A_888/.test(ixS.text) && ixS.text.includes('notes-a.md') === false ? true : ixS.text.includes('⟦INDEX_MARK_A_888⟧'), ixS.text);
const ixR = await tool('wb_read', { session_id: sidOf(ix.text.replace(/\n/g, ' ')) || '', stream: 'content', offset: 1, limit: 3 });
// 从 index 返回里找 notes-a.md 的 session
const ixSidA = (ix.text.match(/session=(ses_[a-z0-9]+)\s+\d+ 行[^\n]*notes-a\.md/) || [])[1];
const ixRead = ixSidA ? await tool('wb_read', { session_id: ixSidA, stream: 'content', offset: 1, limit: 4 }) : { text: 'no sid' };
check('wb_read(stream=content) 读回索引文件', /周报/.test(ixRead.text) && /INDEX_MARK_A_888/.test(ixRead.text), ixRead.text.slice(0, 200));

// ---------- 9. wb_fetch（本地 http server）
const html = '<html><head><title>测试页 WorkBuddy 版</title></head><body><h1>标题</h1>' +
  Array.from({ length: 300 }, (_, i) => `<p>行 ${i + 1} 内容 FETCH_KEYWORD_321 ${'数据'.repeat(30)}</p>`).join('\n') + '</body></html>';
const srv = http.createServer((req, res) => { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }); res.end(html); });
await new Promise(r => srv.listen(0, '127.0.0.1', r));
const port = srv.address().port;
const fe = await tool('wb_fetch', { url: `http://127.0.0.1:${port}/page.html` });
const sidFe = sidOf(fe.text);
check('wb_fetch 抓取本地页并提取标题', /status=200/.test(fe.text) && /测试页 WorkBuddy 版/.test(fe.text) && !!sidFe, fe.text.slice(0, 300));
check('wb_fetch 回包不含中段全部内容', !fe.text.includes('行 250 内容'), `len=${fe.text.length}`);
const feS = await tool('wb_search', { query: 'FETCH_KEYWORD_321' });
check('fetch 正文可被 wb_search 检索', feS.text.includes(sidFe), feS.text);
srv.close();

// ---------- 10. wb_stats / wb_purge
const st = await tool('wb_stats', {});
check('wb_stats 有统计输出', /sessions \d+/.test(st.text) && /索引内容/.test(st.text), st.text);
console.log('--- stats ---\n' + st.text);
const pg = await tool('wb_purge', { scope: 'all', vacuum: true });
check('wb_purge(all) 删除全部并 VACUUM', /删除 \d+ 个 session/.test(pg.text), pg.text);
const st2 = await tool('wb_stats', {});
check('purge 后 sessions 归零', /sessions 0 /.test(st2.text), st2.text);
const rd3 = await tool('wb_read', { session_id: sid1 });
check('purge 后 wb_read 给出可读错误', /找不到 session/.test(rd3.text), rd3.text);
const unk = await tool('wb_nope', {});
check('未知工具返回 isError', unk.isError, unk.text);

// ---------- summary
child.kill();
try { rmSync(tmp, { recursive: true, force: true }); } catch {}
const failed = results.filter(r => !r.pass);
console.log(`\n===== ${results.length - failed.length}/${results.length} PASS =====`);
if (failed.length) { console.log('FAILED:', failed.map(f => f.name).join(' | ')); process.exitCode = 1; }
