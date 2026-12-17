#!/usr/bin/env node
/**
 * wb-context-mode benchmark: spawns the MCP server over stdio and measures
 * ingestion / read / search / batch timings on a deterministic workload.
 * Usage: node bench.mjs [out.json]
 */
import { spawn } from 'node:child_process';
import { createInterface } from 'node:readline';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const tmp = mkdtempSync(join(tmpdir(), 'wbctx-bench-'));
const child = spawn(process.execPath, [join(here, 'server.mjs')], {
  env: { ...process.env, WBCTX_DB: join(tmp, 'bench.db'), CODEBUDDY_PROJECT_DIR: tmp },
  stdio: ['pipe', 'pipe', 'pipe'],
});
let stderr = '';
child.stderr.on('data', d => { stderr += d; });
let nextId = 1;
const pending = new Map();
createInterface({ input: child.stdout }).on('line', line => {
  if (!line.trim()) return;
  let m; try { m = JSON.parse(line); } catch { return; }
  if (m.id != null && pending.has(m.id)) { pending.get(m.id)(m); pending.delete(m.id); }
});
function rpc(method, params) {
  const id = nextId++;
  return new Promise((res, rej) => {
    const timer = setTimeout(() => rej(new Error('rpc timeout ' + method)), 120000);
    pending.set(id, m => { clearTimeout(timer); res(m); });
    child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
  });
}
async function tool(name, args) {
  const t0 = performance.now();
  const r = await rpc('tools/call', { name, arguments: args });
  const ms = performance.now() - t0;
  return { text: r.result?.content?.[0]?.text ?? JSON.stringify(r), ms };
}
const stats = arr => {
  const s = [...arr].sort((a, b) => a - b);
  return { n: s.length, min: +s[0].toFixed(2), median: +s[Math.floor(s.length / 2)].toFixed(2), p95: +s[Math.floor(s.length * 0.95)].toFixed(2), max: +s[s.length - 1].toFixed(2) };
};

await rpc('initialize', { protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 'bench', version: '1' } });
child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n');

const out = { node: process.version, lines: 80000 };
// --- 1. ingestion: 80k lines (~7.3 MB)
const gen = `
const L = [];
for (let i = 1; i <= 80000; i++) {
  if (i === 40000) L.push('MARKER_MID_31337 中段标记：上下文窗口测试');
  else if (i === 79999) L.push('MARKER_TAIL_777 尾部标记');
  else L.push('2026-12-18 04:00:00 INFO order=' + i + ' payload=' + 'x'.repeat(40));
}
console.log(L.join('\\n'));
`;
const ex = await tool('wb_execute', { language: 'javascript', code: gen, label: 'bench-80k' });
const sid = (ex.text.match(/session=(ses_[a-z0-9]+)/) || [])[1];
out.exec = { call_ms: +ex.ms.toFixed(1), reply_chars: ex.text.length, sid_ok: !!sid, indexed_80k: /80000 行/.test(ex.text) };

// --- 2. wb_read hot paths (each call is independent)
const readTimes = async (offset, limit) => {
  const arr = [];
  for (let i = 0; i < 15; i++) {
    const r = await tool('wb_read', { session_id: sid, offset, limit });
    if (i > 0) arr.push(r.ms); // warm-up excluded
  }
  return stats(arr);
};
out.read_tail = await readTimes(79950, 100);
out.read_mid = await readTimes(40000, 100);
const rt = await tool('wb_read', { session_id: sid, offset: 40000, limit: 5 });
out.read_correct = /MARKER_MID_31337/.test(rt.text) && /40000:/.test(rt.text);

// --- 3. search
const st = [];
for (let i = 0; i < 8; i++) { const r = await tool('wb_search', { query: 'MARKER_MID_31337' }); if (i > 0) st.push(r.ms); }
out.search_fts_ms = stats(st);
const sl = [];
for (let i = 0; i < 8; i++) { const r = await tool('wb_search', { query: '尾部标记' }); if (i > 0) sl.push(r.ms); }
out.search_zh_ms = stats(sl);

// --- 4. batch of 12 quick commands
const cmds = Array.from({ length: 12 }, (_, i) => ({ language: 'javascript', code: `console.log('batch-line-${i}')`, label: 'b' + i }));
const bt = await tool('wb_batch', { commands: cmds });
out.batch_12 = { call_ms: +bt.ms.toFixed(1), reply_chars: bt.text.length, all_ok: /成功 12 \/ 失败 0/.test(bt.text) };

// --- 5. shell support probe
const sh = await tool('wb_execute', { language: 'shell', code: 'echo shell-probe-ok' });
out.shell = { works: /exit=0/.test(sh.text) && /shell-probe-ok/.test(sh.text), reply: sh.text.split('\n')[0].slice(0, 120) };

// --- 6. stats
const sm = await tool('wb_stats', {});
out.stats_reply = sm.text;
out.stderr_bytes = stderr.length;
console.log(JSON.stringify(out, null, 2));
if (process.argv[2]) writeFileSync(process.argv[2], JSON.stringify(out, null, 2) + '\n', 'utf8');
child.kill();
try { rmSync(tmp, { recursive: true, force: true }); } catch {}
