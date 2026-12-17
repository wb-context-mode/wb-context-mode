#!/usr/bin/env node
/**
 * wb-context-mode v1.1.0 — WorkBuddy 版 Context Mode
 * 本地零依赖 MCP server（stdio, newline-delimited JSON-RPC）：大输出在本地子进程/文件/网页产生，
 * 全文入 SQLite FTS5 (trigram)，只把首尾若干行+统计回给 agent；之后 wb_search / wb_read 按需取。
 * 运行: node server.mjs (Node >= 22.5 内置 node:sqlite，推荐 Node 24) · 数据: ~/.workbuddy/wb-context/context.db
 */
import { DatabaseSync } from 'node:sqlite';
import { spawn, spawnSync } from 'node:child_process';
import { mkdirSync, writeFileSync, readFileSync, statSync, readdirSync, rmSync, mkdtempSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { join, dirname, resolve } from 'node:path';
import { randomBytes } from 'node:crypto';
const VERSION = '1.1.0', SERVER_NAME = 'wb-context-mode';
const DB_PATH = process.env.WBCTX_DB || join(homedir(), '.workbuddy', 'wb-context', 'context.db');
const MAX_CAPTURE_BYTES = 8 * 1024 * 1024, MAX_LINE_CHARS = 2000, MAX_RETURN_CHARS = 12000, CHUNK_LINES = 40;
const SKIP_DIRS = new Set(['node_modules', '.git', '.svn', '.hg', 'dist', 'build', 'out', '__pycache__', '.venv', 'venv', '.idea', '.vscode', '.next', '.nuxt', 'target', 'coverage', '.cache', '.workbuddy']);
// ---------------------------------------------------------------- helpers
const clamp = (n, lo, hi) => Math.min(hi, Math.max(lo, n)), int = (v, d) => { const n = Number.parseInt(v, 10); return Number.isFinite(n) ? n : d; };
const nowSql = () => new Date().toISOString().slice(0, 19).replace('T', ' '), newSessionId = () => 'ses_' + Date.now().toString(36) + randomBytes(3).toString('hex');
const fmtBytes = n => n < 1024 ? `${n} B` : n < 1048576 ? `${(n / 1024).toFixed(1)} KB` : `${(n / 1048576).toFixed(2)} MB`, fmtMs = ms => ms < 1000 ? `${ms}ms` : `${(ms / 1000).toFixed(2)}s`;
const truncLine = (s, n) => { const t = String(s).replace(/\t/g, '  '); return t.length > n ? t.slice(0, n) + ' …[行已截断]' : t; }, toLines = t => { const a = String(t).split(/\r?\n/); if (a.length && a[a.length - 1] === '') a.pop(); return a; };
const normPath = p => { try { return resolve(p).replace(/\\/g, '/').replace(/\/+$/, ''); } catch { return String(p).replace(/\\/g, '/'); } };
const currentWorkspace = () => normPath(process.env.CODEBUDDY_PROJECT_DIR || process.env.CLAUDE_PROJECT_DIR || process.cwd()), errText = msg => `[wb-context 错误] ${msg}`;
const resolveCwd = cwd => { const t = cwd ? resolve(cwd) : (process.env.CODEBUDDY_PROJECT_DIR || process.cwd()); try { if (statSync(t).isDirectory()) return t; } catch {} return process.cwd(); };
const decodeBuf = (bufs, enc) => { const b = Buffer.concat(bufs); try { return new TextDecoder(enc).decode(b); } catch { return b.toString('utf8'); } };
// ---------------------------------------------------------------- database (schema 与 v1.0 兼容)
mkdirSync(dirname(DB_PATH), { recursive: true });
const db = new DatabaseSync(DB_PATH);
db.exec(`
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
CREATE TABLE IF NOT EXISTS sessions (id TEXT PRIMARY KEY, workspace TEXT NOT NULL, kind TEXT NOT NULL, language TEXT, label TEXT, code TEXT, exit_code INTEGER, duration_ms INTEGER, stdout_bytes INTEGER DEFAULT 0, stderr_bytes INTEGER DEFAULT 0, total_lines INTEGER DEFAULT 0, created_at TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_sessions_ws ON sessions(workspace, kind);
CREATE TABLE IF NOT EXISTS chunks (id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL, stream TEXT NOT NULL, line_start INTEGER NOT NULL, line_end INTEGER NOT NULL, content TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_chunks_session ON chunks(session_id, stream, line_start);
CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(content, tokenize='trigram');
CREATE TRIGGER IF NOT EXISTS chunks_ai AFTER INSERT ON chunks BEGIN INSERT INTO chunks_fts(rowid, content) VALUES (new.id, new.content); END;
CREATE TRIGGER IF NOT EXISTS chunks_ad AFTER DELETE ON chunks BEGIN DELETE FROM chunks_fts WHERE rowid = old.id; END;
CREATE TABLE IF NOT EXISTS counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL DEFAULT 0);
`);
function bumpCounter(name, by = 1) { try { db.prepare('INSERT INTO counters(name, value) VALUES (?, ?) ON CONFLICT(name) DO UPDATE SET value = value + ?').run(name, by, by); } catch {} }
function tx(fn) { db.exec('BEGIN'); try { const r = fn(); db.exec('COMMIT'); return r; } catch (e) { try { db.exec('ROLLBACK'); } catch {} throw e; } }
const stmtInsertSession = db.prepare(`INSERT INTO sessions
  (id, workspace, kind, language, label, code, exit_code, duration_ms, stdout_bytes, stderr_bytes, total_lines, created_at)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
const stmtInsertChunk = db.prepare('INSERT INTO chunks (session_id, stream, line_start, line_end, content) VALUES (?, ?, ?, ?, ?)');
/** 按行分块入 chunks（触发器同步 FTS5）；每块 ≤ CHUNK_LINES 行 —— wb_read 用 line_start 区间定位依赖此不变量 */
function storeOutput(sessionId, stream, text) {
  const raw = toLines(text), n = raw.length;
  if (!n) return 0;
  tx(() => { for (let i = 0; i < n; i += CHUNK_LINES) { const block = raw.slice(i, i + CHUNK_LINES).map(l => l.length > MAX_LINE_CHARS ? l.slice(0, MAX_LINE_CHARS) : l); stmtInsertChunk.run(sessionId, stream, i + 1, i + block.length, block.join('\n')); } });
  return n;
}
function createSession(row) {
  stmtInsertSession.run(row.id, row.workspace, row.kind, row.language ?? null, row.label ?? null, row.code ? String(row.code).slice(0, 2000) : null, row.exit_code ?? null, row.duration_ms ?? null, row.stdout_bytes ?? 0, row.stderr_bytes ?? 0, row.total_lines ?? 0, nowSql());
}
function deleteSessions(ids) {
  const delC = db.prepare('DELETE FROM chunks WHERE session_id = ?'), delS = db.prepare('DELETE FROM sessions WHERE id = ?');
  tx(() => { for (const id of ids) { delC.run(id); delS.run(id); } });
  return ids.length;
}
// ---------------------------------------------------------------- subprocess
function killTree(child) {
  if (!child || !child.pid) return;
  try { if (process.platform === 'win32') spawn('taskkill', ['/PID', String(child.pid), '/T', '/F'], { windowsHide: true, stdio: 'ignore' }); else child.kill('SIGKILL'); } catch {}
  try { child.kill('SIGKILL'); } catch {}
}
/** 运行子进程捕获 stdout/stderr；单流上限 8MB，超时杀进程树并 1.5s 兜底收尾 */
function runProcess(cmd, args, { cwd, timeoutMs, encoding = 'utf8' }) {
  return new Promise(res => {
    const r = { stdout: '', stderr: '', stdoutBytes: 0, stderrBytes: 0, truncated: false, timedOut: false, exitCode: null, signal: null, error: null };
    let child; try { child = spawn(cmd, args, { cwd, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'] }); } catch (e) { r.error = e.message || String(e); return res(r); }
    const ob = [], eb = []; let olen = 0, elen = 0, done = false, hard;
    const finish = () => { if (done) return; done = true; clearTimeout(timer); clearTimeout(hard); r.stdout = decodeBuf(ob, encoding); r.stderr = decodeBuf(eb, encoding); r.stdoutBytes = olen; r.stderrBytes = elen; res(r); };
    const timer = setTimeout(() => { r.timedOut = true; killTree(child); hard = setTimeout(finish, 1500); }, timeoutMs);
    const onData = (arr, d, isErr) => { const cur = isErr ? elen : olen; if (cur >= MAX_CAPTURE_BYTES) { r.truncated = true; return; } arr.push(d); if (isErr) elen += d.length; else olen += d.length; };
    child.stdout.on('data', d => onData(ob, d, false));
    child.stderr.on('data', d => onData(eb, d, true));
    child.on('error', e => { r.error = e.message || String(e); finish(); });
    child.on('close', (code, signal) => { r.exitCode = code; r.signal = signal; finish(); });
  });
}
function normalizeLang(l) {
  const x = String(l || 'javascript').toLowerCase();
  return ['javascript', 'js', 'node', 'mjs'].includes(x) ? 'javascript' : ['python', 'py', 'python3'].includes(x) ? 'python' : ['shell', 'bash', 'sh', 'cmd'].includes(x) ? 'shell' : x;
}
let shellCache = null;
/** shell 解析：WBCTX_SHELL > PATH 里的 bash > (Windows) cmd.exe 回退（WorkBuddy 启动的子进程 PATH 里没有 bash） */
function resolveShell() {
  if (shellCache) return shellCache;
  if (process.env.WBCTX_SHELL) return (shellCache = { cmd: process.env.WBCTX_SHELL, mode: /cmd(\.exe)?$/i.test(process.env.WBCTX_SHELL) ? 'cmd' : 'posix' });
  const has = cmd => { try { return !spawnSync(cmd, ['-c', 'exit 0'], { timeout: 3000, windowsHide: true, stdio: 'ignore' }).error; } catch { return false; } };
  if (process.platform === 'win32') return (shellCache = has('bash') ? { cmd: 'bash', mode: 'posix' } : { cmd: process.env.ComSpec || 'C:\\Windows\\System32\\cmd.exe', mode: 'cmd' });
  return (shellCache = { cmd: has('bash') ? 'bash' : 'sh', mode: 'posix' });
}
async function runScript(language, code, { cwd, timeoutMs }) {
  const lang = normalizeLang(language), sh = lang === 'shell' ? resolveShell() : null;
  let tmp = null;
  try {
    if (lang === 'javascript') { tmp = mkdtempSync(join(tmpdir(), 'wbctx-')); const f = join(tmp, 'script.mjs'); writeFileSync(f, code, 'utf8'); return await runProcess(process.execPath, [f], { cwd, timeoutMs }); }
    if (lang === 'python') { tmp = mkdtempSync(join(tmpdir(), 'wbctx-')); const f = join(tmp, 'script.py'); writeFileSync(f, code, 'utf8'); return await runProcess(process.env.WBCTX_PYTHON || 'python', [f], { cwd, timeoutMs }); }
    if (lang === 'shell') return sh.mode === 'cmd' ? await runProcess(sh.cmd, ['/d', '/s', '/c', code], { cwd, timeoutMs, encoding: 'gb18030' }) : await runProcess(sh.cmd, ['-c', code], { cwd, timeoutMs });
    return { stdout: '', stderr: '', stdoutBytes: 0, stderrBytes: 0, truncated: false, timedOut: false, exitCode: null, signal: null, error: `不支持的语言 "${language}"（可用: javascript / python / shell）` };
  } finally { if (tmp) { try { rmSync(tmp, { recursive: true, force: true }); } catch {} } }
}
// ---------------------------------------------------------------- reply helpers
function blockLines(lines, title, arr, startNo, maxChars = 300) { lines.push(`── ${title} ──`); for (let i = 0; i < arr.length; i++) lines.push(`${startNo + i}: ${truncLine(arr[i], maxChars)}`); }
const capReply = text => text.length <= MAX_RETURN_CHARS ? text : text.slice(0, MAX_RETURN_CHARS) + '\n…[回包超过 12000 字符已截断；完整内容在索引里，用 wb_search / wb_read 取]';
// ---------------------------------------------------------------- execute / batch
async function execOne(c, ws, cwd, kind) {
  const lang = normalizeLang(c.language || 'javascript'), timeoutMs = clamp(int(c.timeout_ms, 60000), 1000, 600000);
  const sid = newSessionId(), t0 = Date.now(), r = await runScript(lang, String(c.code ?? ''), { cwd, timeoutMs }), dur = Date.now() - t0;
  const ol = storeOutput(sid, 'stdout', r.stdout), el = storeOutput(sid, 'stderr', r.stderr);
  const label = c.label ? String(c.label).slice(0, kind === 'batch' ? 80 : 120) : null;
  createSession({ id: sid, workspace: ws, kind, language: lang, label, code: String(c.code ?? ''), exit_code: r.exitCode, duration_ms: dur, stdout_bytes: r.stdoutBytes, stderr_bytes: r.stderrBytes, total_lines: ol + el });
  bumpCounter(kind);
  return { sid, lang, label, r, dur, ol, el };
}
function buildExecReply({ sid, lang, label, r, dur, ol, el }, headLines, tailLines) {
  const L = [], stored = ol + el, note = r.error ? ' · 未执行（无输出入索引）' : stored ? ' · 全文已入 FTS5 索引' : ' · 无输出（未写入索引）';
  L.push(`session=${sid} language=${lang}${label ? ` label="${label}"` : ''} exit=${r.exitCode} ${fmtMs(dur)}${r.timedOut ? ' · 已超时终止' : ''}${r.error ? ' · 启动失败: ' + r.error : ''}`);
  L.push(`stdout ${ol} 行 / ${fmtBytes(r.stdoutBytes)} · stderr ${el} 行 / ${fmtBytes(r.stderrBytes)}${note}${r.truncated ? ' · ⚠ 输出超过 8MB 上限，超出部分未捕获' : ''}`);
  if (ol) {
    const so = toLines(r.stdout), head = Math.min(headLines, so.length), tail = Math.min(tailLines, Math.max(0, so.length - head));
    if (head > 0) blockLines(L, `stdout 头部 ${head}/${so.length} 行`, so.slice(0, head), 1);
    if (tail > 0) blockLines(L, `stdout 尾部 ${tail}/${so.length} 行`, so.slice(so.length - tail), so.length - tail + 1);
    if (so.length > head + tail) L.push(`… 省略 ${so.length - head - tail} 行（在索引里）`);
  }
  if (el) { const se = toLines(r.stderr), n = Math.min(se.length, 10); blockLines(L, `stderr ${n}/${se.length} 行`, se.slice(0, n), 1); if (se.length > n) L.push(`… stderr 还有 ${se.length - n} 行（在索引里）`); }
  if (stored > headLines + tailLines) L.push(`[检索] wb_search(query="关键词", session_id="${sid}")  ·  [分段读] wb_read(session_id="${sid}", offset=1, limit=100)`);
  return capReply(L.join('\n'));
}
async function toolExecute(args) {
  const code = String(args.code ?? '');
  if (!code.trim()) return errText('code 不能为空');
  const head = clamp(int(args.head_lines, 12), 0, 100), tail = clamp(int(args.tail_lines, 8), 0, 100);
  const x = await execOne({ language: args.language, code, label: args.label, timeout_ms: args.timeout_ms }, currentWorkspace(), resolveCwd(args.cwd), 'execute');
  return buildExecReply(x, head, tail);
}
async function toolBatch(args) {
  const cmds = Array.isArray(args.commands) ? args.commands.slice(0, 20) : [];
  if (!cmds.length) return errText('commands 需为非空数组，每项 {language?, code, label?, timeout_ms?}');
  const ws = currentWorkspace(), cwd = resolveCwd(args.cwd), L = [];
  let ok = 0, fail = 0, idx = 0;
  for (const c of cmds) {
    idx++;
    const code = String(c?.code ?? '');
    if (!code.trim()) { fail++; L.push(`[${idx}] 跳过：code 为空`); continue; }
    const x = await execOne({ ...c, code }, ws, cwd, 'batch'), r = x.r, passed = r.exitCode === 0 && !r.error && !r.timedOut;
    if (passed) ok++; else fail++;
    const firstOut = (toLines(r.stdout).find(l => l.trim()) || '').trim();
    let line = `[${idx}] ${x.label ? `"${x.label}" ` : ''}exit=${r.exitCode}${r.timedOut ? ' 超时' : ''}${r.error ? ' ' + r.error : ''} · ${x.ol} 行/${fmtBytes(r.stdoutBytes)}${x.el ? ` · stderr ${x.el} 行` : ''} · ${fmtMs(x.dur)} → session=${x.sid}`;
    if (firstOut) line += ` · 首行: ${truncLine(firstOut, 120)}`;
    L.push(line);
    if (!passed) for (const s of toLines(r.stderr).filter(l => l.trim()).slice(0, 4)) L.push(`      stderr: ${truncLine(s, 160)}`);
  }
  return capReply([`wb_batch · ${ok + fail} 条完成（成功 ${ok} / 失败 ${fail}）`, ...L].join('\n'));
}
// ---------------------------------------------------------------- fetch
const ENT = { nbsp: ' ', amp: '&', lt: '<', gt: '>', quot: '"', apos: "'" };
/** 单趟实体解码：保证 "&amp;lt;" 只解成 "&lt;" 而不会二次解成 "<" */
function decodeEntities(s) {
  return String(s).replace(/&(#x[0-9a-f]+|#\d+|[a-z]+);/gi, (m, e) => {
    if (e[0] === '#') {
      const n = e[1] === 'x' || e[1] === 'X' ? parseInt(e.slice(2), 16) : parseInt(e.slice(1), 10);
      try { return String.fromCodePoint(n); } catch { return m; }
    }
    return ENT[e.toLowerCase()] ?? m;
  });
}
function htmlToText(html) {
  let s = String(html);
  s = s.replace(/<script[\s\S]*?<\/script>/gi, ' ').replace(/<style[\s\S]*?<\/style>/gi, ' ').replace(/<noscript[\s\S]*?<\/noscript>/gi, ' ').replace(/<svg[\s\S]*?<\/svg>/gi, ' ')
    .replace(/<br\s*\/?>/gi, '\n').replace(/<\/(p|div|li|h[1-6]|tr|section|article|header|footer|pre|table|ul|ol)>/gi, '\n').replace(/<[^>]+>/g, ' ');
  s = decodeEntities(s);
  return s.replace(/[ \t\f\v\u00a0]+/g, ' ').replace(/ *\n */g, '\n').replace(/\n{3,}/g, '\n\n').trim();
}
async function toolFetch(args) {
  const url = String(args.url ?? '').trim();
  if (!/^https?:\/\//i.test(url)) return errText('url 需为 http(s) 链接');
  const timeoutMs = clamp(int(args.timeout_ms, 20000), 1000, 120000), headLines = clamp(int(args.head_lines, 12), 0, 100), extract = args.extract !== false;
  const ctrl = new AbortController(), timer = setTimeout(() => ctrl.abort(), timeoutMs), t0 = Date.now();
  let resp, buf;
  try {
    resp = await fetch(url, { signal: ctrl.signal, redirect: 'follow', headers: { 'user-agent': `wb-context-mode/${VERSION}`, accept: '*/*' } });
    buf = Buffer.from(await resp.arrayBuffer());
  } catch (e) {
    clearTimeout(timer);
    return errText(`抓取失败: ${e.message || e}。可改用 wb_execute(language="shell", code="curl -sL -o out.html '${url}'") 再用 wb_index 索引。`);
  }
  clearTimeout(timer);
  const dur = Date.now() - t0, ws = currentWorkspace(), sid = newSessionId(), ct = resp.headers.get('content-type') || '';
  let text = buf.toString('utf8'), title = '';
  if (extract && /html/i.test(ct)) {
    const m = text.match(/<title[^>]*>([\s\S]*?)<\/title>/i);
    if (m) title = decodeEntities(m[1].replace(/\s+/g, ' ').trim()).slice(0, 200);
    text = htmlToText(text);
  }
  const lineCount = storeOutput(sid, 'content', text), bytes = Buffer.byteLength(text, 'utf8'), all = toLines(text), head = all.slice(0, headLines);
  createSession({ id: sid, workspace: ws, kind: 'fetch', language: null, label: url.slice(0, 300), code: null, exit_code: resp.status, duration_ms: dur, stdout_bytes: bytes, stderr_bytes: 0, total_lines: lineCount });
  bumpCounter('fetch');
  const L = [
    `session=${sid} status=${resp.status} ${fmtMs(dur)} · ${fmtBytes(bytes)} / ${lineCount} 行${title ? ` · 标题: ${title}` : ''}`,
    `content-type: ${ct || '(none)'}${extract && /html/i.test(ct) ? ' · 已提取正文文本' : ''} · 全文已入 FTS5 索引`,
  ];
  if (head.length) blockLines(L, `正文头部 ${head.length}/${all.length} 行`, head, 1);
  if (all.length > head.length) {
    L.push(`… 省略 ${all.length - head.length} 行`);
    L.push(`[检索] wb_search(query="关键词", session_id="${sid}")  ·  [分段读] wb_read(session_id="${sid}", stream="content", offset=1, limit=100)`);
  }
  return capReply(L.join('\n'));
}
// ---------------------------------------------------------------- search / read
const escLike = s => String(s).replace(/[\\%_]/g, m => '\\' + m);
function likeSnip(content, terms) {
  const low = content.toLowerCase();
  let pos = -1, len = 0;
  for (const t of terms) { const i = low.indexOf(t.toLowerCase()); if (i >= 0 && (pos < 0 || i < pos)) { pos = i; len = t.length; } }
  if (pos < 0) return content.replace(/\s*\n\s*/g, ' ⏎ ').slice(0, 320);
  const from = Math.max(0, pos - 90), to = Math.min(content.length, pos + len + 130);
  return ((from > 0 ? '…' : '') + content.slice(from, pos) + '⟦' + content.slice(pos, pos + len) + '⟧' + content.slice(pos + len, to) + (to < content.length ? '…' : '')).replace(/\s*\n\s*/g, ' ⏎ ').slice(0, 320);
}
function toolSearch(args) {
  const query = String(args.query ?? '').trim();
  if (!query) return errText('query 不能为空');
  const limit = clamp(int(args.limit, 5), 1, 30), sid = args.session_id ? String(args.session_id) : null, all = !!args.all_workspaces, ws = currentWorkspace();
  const terms = query.split(/\s+/).filter(Boolean), where = all ? '全部 workspace' : 'workspace=' + ws;
  const scope = (conds, params) => { if (sid) { conds.push('c.session_id = ?'); params.push(sid); } if (!all) { conds.push('s.workspace = ?'); params.push(ws); } };
  let rows = [], mode = 'fts';
  if (terms.length && terms.every(t => t.length >= 3)) {
    try {
      const conds = ['chunks_fts MATCH ?'], params = [terms.map(t => '"' + t.replace(/"/g, '""') + '"').join(' AND ')];
      scope(conds, params);
      rows = db.prepare(`SELECT c.session_id sid, c.stream stream, c.line_start ls, c.line_end le, snippet(chunks_fts, 0, '⟦', '⟧', '…', 16) snip
        FROM chunks_fts JOIN chunks c ON c.id = chunks_fts.rowid JOIN sessions s ON s.id = c.session_id
        WHERE ${conds.join(' AND ')} ORDER BY rank LIMIT ?`).all(...params, limit)
        .map(r => ({ sid: r.sid, stream: r.stream, ls: r.ls, le: r.le, snip: String(r.snip).replace(/\s*\n\s*/g, ' ⏎ ').slice(0, 320) }));
    } catch { rows = []; }
  }
  if (!rows.length) { // LIKE 回退：每个词各自 LIKE 再 AND（保持与 FTS 空格=AND 的语义一致）
    mode = 'like';
    try {
      const conds = [], params = [];
      for (const t of terms) { conds.push("c.content LIKE ? ESCAPE '\\'"); params.push('%' + escLike(t) + '%'); }
      scope(conds, params);
      rows = db.prepare(`SELECT c.session_id sid, c.stream stream, c.line_start ls, c.line_end le, c.content content
        FROM chunks c JOIN sessions s ON s.id = c.session_id WHERE ${conds.join(' AND ')} LIMIT ?`).all(...params, limit)
        .map(r => ({ sid: r.sid, stream: r.stream, ls: r.ls, le: r.le, snip: likeSnip(r.content, terms) }));
    } catch { rows = []; }
  }
  bumpCounter('search');
  if (!rows.length) return `wb_search "${query}" · 0 条匹配（${where}，已试 FTS5 trigram${mode === 'like' ? '+LIKE' : ''}）\n换个关键词；或 wb_read 直接看 session；或 wb_execute 重跑产生输出。`;
  const L = [`wb_search "${query}" · ${rows.length} 条匹配（${mode === 'fts' ? 'FTS5 trigram' : 'LIKE 子串'}，${where}）`];
  rows.forEach((r, i) => { L.push(`#${i + 1} session=${r.sid} ${r.stream} 行${r.ls}-${r.le}`); L.push(`   ${r.snip}`); });
  L.push(`[读原处] wb_read(session_id="…", stream="…", offset=行号, limit=100)`);
  return capReply(L.join('\n'));
}
function toolRead(args) {
  const sid = String(args.session_id ?? '').trim(), sess = sid ? db.prepare('SELECT id, kind, label FROM sessions WHERE id = ?').get(sid) : null;
  if (!sid) return errText('session_id 不能为空');
  if (!sess) return errText(`找不到 session "${sid}"（可能已被 wb_purge 清理）`);
  const stream = String(args.stream || (sess.kind === 'fetch' ? 'content' : 'stdout')), offset = Math.max(1, int(args.offset, 1)), limit = clamp(int(args.limit, 100), 1, 400);
  const total = (db.prepare('SELECT line_end FROM chunks WHERE session_id = ? AND stream = ? ORDER BY line_start DESC LIMIT 1').get(sid, stream) || {}).line_end;
  if (!total) return errText(`session ${sid} 的 stream "${stream}" 没有内容（可用: stdout / stderr / content）`);
  if (offset > total) return `session=${sid} stream=${stream} 行 ${offset} / 共 ${total} 行 · 超出范围（无内容）`;
  // 块长 ≤ CHUNK_LINES，覆盖 [offset, offset+limit-1] 的块其 line_start 必在 [offset-CHUNK_LINES+1, offset+limit-1] 内 → 走 (session_id, stream, line_start) 索引区间
  const rows = db.prepare(`SELECT line_start, content FROM chunks WHERE session_id = ? AND stream = ? AND line_start BETWEEN ? AND ? AND line_end >= ? ORDER BY line_start`).all(sid, stream, Math.max(1, offset - CHUNK_LINES + 1), offset + limit - 1, offset);
  const last = Math.min(offset + limit - 1, total), L = [`session=${sid} stream=${stream} 行 ${offset}-${last} / 共 ${total} 行${sess.label ? ` · ${String(sess.label).slice(0, 80)}` : ''}`];
  let chars = 0, consumed = 0, stop = false;
  for (const c of rows) {
    const lines = c.content.split('\n');
    for (let i = 0; i < lines.length; i++) {
      const ln = c.line_start + i;
      if (ln < offset || ln > last) continue;
      const out = `${ln}: ${truncLine(lines[i], 600)}`;
      if (chars + out.length > 10000) { stop = true; break; }
      L.push(out); chars += out.length + 1; consumed++;
    }
    if (stop) break;
  }
  const next = offset + consumed;
  if (next <= total) L.push(`… 下一段: wb_read(session_id="${sid}", stream="${stream}", offset=${next}, limit=${limit})${stop ? '（字符预算到了）' : ''}`);
  bumpCounter('read');
  return capReply(L.join('\n'));
}
// ---------------------------------------------------------------- index / stats / purge / doctor
function collectFiles(paths, maxFiles, maxFileBytes) {
  const files = [], skipped = { binary: 0, tooBig: 0, missing: 0, overflow: false };
  const add = p => {
    if (files.length >= maxFiles) { skipped.overflow = true; return; }
    let st; try { st = statSync(p); } catch { skipped.missing++; return; }
    if (p.length > 2000) { skipped.missing++; return; }
    if (st.size > maxFileBytes) { skipped.tooBig++; return; } else if (st.size === 0) return;
    let buf; try { buf = readFileSync(p); } catch { skipped.missing++; return; }
    if (buf.subarray(0, 4096).includes(0)) { skipped.binary++; return; }
    files.push({ path: p, text: buf.toString('utf8') });
  };
  const walk = (dir, depth) => {
    if (depth > 6) return;
    let ents; try { ents = readdirSync(dir, { withFileTypes: true }); } catch { return; }
    for (const e of ents) {
      if (files.length >= maxFiles) { skipped.overflow = true; return; }
      const p = join(dir, e.name);
      if (e.isDirectory()) { if (!SKIP_DIRS.has(e.name)) walk(p, depth + 1); }
      else if (e.isFile()) add(p);
    }
  };
  for (const raw of paths) {
    if (files.length >= maxFiles) { skipped.overflow = true; break; }
    let st; try { st = statSync(raw); } catch { skipped.missing++; continue; }
    if (st.isDirectory()) walk(raw, 0); else if (st.isFile()) add(raw);
  }
  return { files, skipped };
}
function toolIndex(args) {
  const paths = Array.isArray(args.paths) ? args.paths.map(String) : (args.path ? [String(args.path)] : []);
  if (!paths.length) return errText('paths 需为非空数组（文件或目录路径）');
  const maxFiles = clamp(int(args.max_files, 200), 1, 1000), maxFileKb = clamp(int(args.max_file_kb, 512), 1, 8192);
  const ws = currentWorkspace(), { files, skipped } = collectFiles(paths, maxFiles, maxFileKb * 1024), L = [];
  let totalBytes = 0, totalLines = 0;
  for (const f of files) {
    const sid = newSessionId(), lines = storeOutput(sid, 'content', f.text), bytes = Buffer.byteLength(f.text, 'utf8');
    totalBytes += bytes; totalLines += lines;
    createSession({ id: sid, workspace: ws, kind: 'index', language: null, label: normPath(f.path), code: null, exit_code: 0, duration_ms: null, stdout_bytes: bytes, stderr_bytes: 0, total_lines: lines });
    if (L.length < 30) L.push(`session=${sid} ${String(lines).padStart(5)} 行 ${String(fmtBytes(bytes)).padStart(9)}  ${normPath(f.path)}`);
    bumpCounter('indexFile');
  }
  const head = `wb_index · 已索引 ${files.length} 个文件 · ${fmtBytes(totalBytes)} / ${totalLines} 行` +
    `（跳过: 二进制 ${skipped.binary} · 超限 ${skipped.tooBig} · 不存在 ${skipped.missing}${skipped.overflow ? ' · 已达文件数上限' : ''}）`;
  const out = [head, ...L];
  if (files.length > 30) out.push(`… 另有 ${files.length - 30} 个文件已入索引未列出`);
  if (files.length) out.push(`[检索] wb_search(query="关键词", session_id="ses_…")  ·  全库: wb_search(query="关键词")`);
  return capReply(out.join('\n'));
}
function toolStats() {
  const ws = currentWorkspace();
  const rows = db.prepare(`SELECT kind, COUNT(*) n, COALESCE(SUM(stdout_bytes + stderr_bytes),0) bytes, COALESCE(SUM(total_lines),0) lines FROM sessions WHERE workspace = ? GROUP BY kind`).all(ws);
  const total = rows.reduce((a, r) => ({ n: a.n + r.n, bytes: a.bytes + r.bytes, lines: a.lines + r.lines }), { n: 0, bytes: 0, lines: 0 });
  const counters = db.prepare('SELECT name, value FROM counters').all();
  let dbSize = 0;
  try { dbSize += statSync(DB_PATH).size; } catch {}
  try { dbSize += statSync(DB_PATH + '-wal').size; } catch {}
  const L = [`wb-context · workspace=${ws}`, `sessions ${total.n} · 索引内容 ${fmtBytes(total.bytes)} / ${total.lines} 行 · db ${fmtBytes(dbSize)}`];
  for (const r of rows) L.push(`  ${r.kind}: ${r.n} 个 · ${fmtBytes(r.bytes)} · ${r.lines} 行`);
  if (counters.length) L.push('counters: ' + counters.map(c => `${c.name}=${c.value}`).join(' · '));
  L.push(`db: ${DB_PATH}`);
  return L.join('\n');
}
function toolPurge(args) {
  const scope = String(args.scope || 'workspace');
  if (!['workspace', 'session', 'older', 'all'].includes(scope)) return errText('scope 需为 workspace | session | older | all');
  let ids = [];
  if (scope === 'session') {
    const sid = String(args.session_id ?? '').trim();
    if (!sid) return errText('scope=session 需要 session_id');
    ids = db.prepare('SELECT id FROM sessions WHERE id = ?').all(sid).map(r => r.id);
  } else if (scope === 'all') ids = db.prepare('SELECT id FROM sessions').all().map(r => r.id);
  else if (scope === 'older') {
    const days = Math.max(1, int(args.older_than_days, 7));
    const cutoff = new Date(Date.now() - days * 86400000).toISOString().slice(0, 19).replace('T', ' ');
    ids = db.prepare('SELECT id FROM sessions WHERE created_at < ?').all(cutoff).map(r => r.id);
  } else ids = db.prepare('SELECT id FROM sessions WHERE workspace = ?').all(currentWorkspace()).map(r => r.id);
  const n = deleteSessions(ids);
  if (args.vacuum === true) { try { db.exec('VACUUM'); } catch {} }
  let dbSize = 0; try { dbSize = statSync(DB_PATH).size; } catch {}
  return `wb_purge scope=${scope} · 删除 ${n} 个 session · db 现在 ${fmtBytes(dbSize)}`;
}
function toolDoctor() {
  const L = [`wb-context-mode v${VERSION} · ${SERVER_NAME}`, `node ${process.version} · ${process.platform} ${process.arch}`];
  try { L.push(`sqlite ${db.prepare('SELECT sqlite_version() v').get().v} · node:sqlite`); } catch (e) { L.push(`sqlite FAIL: ${e.message}`); }
  try { L.push(`fts5 trigram: ok (chunks=${db.prepare('SELECT count(*) c FROM chunks').get().c}, fts=${db.prepare('SELECT count(*) c FROM chunks_fts').get().c})`); } catch (e) { L.push(`fts5 trigram FAIL: ${e.message}`); }
  const probe = (cmd, args) => {
    try {
      const r = spawnSync(cmd, args, { timeout: 4000, windowsHide: true, encoding: 'utf8' });
      if (r.error) return `${cmd}: 不可用 (${r.error.code || r.error.message})`;
      return `${cmd}: ${(r.stdout || r.stderr || '').split(/\r?\n/)[0].slice(0, 80)}`;
    } catch (e) { return `${cmd}: 不可用 (${e.message})`; }
  };
  const bp = probe('bash', ['--version']), sh = resolveShell();
  L.push(sh.cmd === 'bash' ? bp : `${bp} → 回退 ${sh.cmd}${sh.mode === 'cmd' ? '（cmd.exe 语法）' : ''}`);
  L.push(probe(process.env.WBCTX_PYTHON || 'python', ['--version']));
  let dbSize = 0; try { dbSize = statSync(DB_PATH).size; } catch {}
  L.push(`db: ${DB_PATH} (${fmtBytes(dbSize)})`, `workspace: ${currentWorkspace()}`, `cwd: ${process.cwd()}`);
  return L.join('\n');
}
// ---------------------------------------------------------------- tool registry
const T = (name, description, properties = {}, required) => ({ name, description, inputSchema: { type: 'object', properties, ...(required ? { required } : {}) } });
const P_LANG = { type: 'string', enum: ['javascript', 'python', 'shell'], description: '语言，默认 javascript' };
const P_CMD = { type: 'object', properties: { language: { type: 'string', enum: ['javascript', 'python', 'shell'] }, code: { type: 'string' }, label: { type: 'string' }, timeout_ms: { type: 'integer' } }, required: ['code'] };
const TOOLS = [
  T('wb_execute', '在本地子进程跑代码（javascript / python / shell），stdout/stderr 全文写入本地 SQLite FTS5 索引，只把首尾若干行+统计放回上下文。适合输出可能很大或之后要反复检索的命令（日志分析、批量处理、解析大 JSON、跑脚本）。之后用 wb_search 搜关键词、wb_read 分段读全文。', { language: P_LANG, code: { type: 'string', description: '要执行的代码或 shell 命令' }, label: { type: 'string', description: '可选标签，便于识别与统计' }, cwd: { type: 'string', description: '工作目录，默认当前工作区' }, timeout_ms: { type: 'integer', description: '超时毫秒，默认 60000，最大 600000' }, head_lines: { type: 'integer', description: '回包保留 stdout 头部的行数，默认 12，最大 100' }, tail_lines: { type: 'integer', description: '回包保留 stdout 尾部的行数，默认 8，最大 100' } }, ['code']),
  T('wb_batch', '顺序执行多条命令/脚本（最多 20 条），每条输出都全文入索引，只回每条的紧凑摘要（exit code、行数/字节、首行、失败时的 stderr 头几行）。适合一次跑多条 grep/检查命令而不炸上下文。', { commands: { type: 'array', description: '命令列表，每项 {language?, code, label?, timeout_ms?}', items: P_CMD }, cwd: { type: 'string', description: '工作目录，默认当前工作区' } }, ['commands']),
  T('wb_fetch', '抓取 http(s) URL，全文（HTML 自动提取正文文本）入 FTS5 索引，只回状态码、标题、大小和头部若干行。之后用 wb_search / wb_read 检索正文。', { url: { type: 'string', description: 'http(s) 链接' }, extract: { type: 'boolean', description: 'HTML 是否转正文文本，默认 true' }, timeout_ms: { type: 'integer', description: '超时毫秒，默认 20000' }, head_lines: { type: 'integer', description: '回包保留的头部行数，默认 12' } }, ['url']),
  T('wb_search', '在本地 FTS5 索引里全文检索（trigram，中英文子串均可，词长 <3 时回退 LIKE）。返回命中片段 + session_id + 行号，用 wb_read 看上下文。', { query: { type: 'string', description: '关键词，空格分隔为 AND' }, limit: { type: 'integer', description: '最多返回条数，默认 5，最大 30' }, session_id: { type: 'string', description: '只在该 session 内搜' }, all_workspaces: { type: 'boolean', description: '默认 false，只搜当前 workspace' } }, ['query']),
  T('wb_read', '按行号区间读取某个 session 的输出（stdout / stderr / content），是 wb_search 命中后的配套读取工具。', { session_id: { type: 'string', description: 'session id（如 ses_xxx）' }, stream: { type: 'string', enum: ['stdout', 'stderr', 'content'], description: '默认 stdout（fetch/index 为 content）' }, offset: { type: 'integer', description: '起始行号（1-based），默认 1' }, limit: { type: 'integer', description: '最多行数，默认 100，最大 400' } }, ['session_id']),
  T('wb_index', '把指定文件或目录的文本内容索引进 FTS5（跳过二进制、超限文件和 node_modules/.git 等目录），每个文件一个 session，之后可 wb_search 检索。适合先索引大日志/文档/代码库再搜，而不是整文件读进上下文。', { paths: { type: 'array', items: { type: 'string' }, description: '文件或目录路径列表' }, max_files: { type: 'integer', description: '最多索引文件数，默认 200，最大 1000' }, max_file_kb: { type: 'integer', description: '单文件大小上限 KB，默认 512' } }, ['paths']),
  T('wb_stats', '查看当前 workspace 的索引统计：session 数、已索引字节/行数、数据库大小、工具调用计数。'),
  T('wb_purge', '清理索引：scope=workspace（默认，当前工作区全部）| session（指定 session_id）| older（older_than_days 天前）| all（全部）。可加 vacuum=true 回收磁盘。', { scope: { type: 'string', enum: ['workspace', 'session', 'older', 'all'], description: '默认 workspace' }, session_id: { type: 'string' }, older_than_days: { type: 'integer' }, vacuum: { type: 'boolean' } }),
  T('wb_doctor', '自检：node/sqlite 版本、FTS5 trigram 是否可用、bash/python 探测、数据库路径与大小、workspace。'),
];
const HANDLERS = { wb_execute: toolExecute, wb_batch: toolBatch, wb_fetch: toolFetch, wb_search: toolSearch, wb_read: toolRead, wb_index: toolIndex, wb_stats: toolStats, wb_purge: toolPurge, wb_doctor: toolDoctor };
// ---------------------------------------------------------------- MCP stdio
function send(msg) { try { process.stdout.write(JSON.stringify(msg) + '\n'); } catch {} }
async function handleRequest(msg) {
  const { id, method, params } = msg;
  if (method === 'initialize') return send({ jsonrpc: '2.0', id, result: { protocolVersion: (params && params.protocolVersion) || '2025-06-18', capabilities: { tools: { listChanged: false } }, serverInfo: { name: SERVER_NAME, version: VERSION } } });
  if (method === 'notifications/initialized' || method === 'initialized' || id == null) return;
  if (method === 'ping') return send({ jsonrpc: '2.0', id, result: {} });
  if (method === 'tools/list') return send({ jsonrpc: '2.0', id, result: { tools: TOOLS } });
  if (method === 'tools/call') {
    const name = params && params.name, args = (params && params.arguments) || {}, fn = HANDLERS[name];
    if (!fn) return send({ jsonrpc: '2.0', id, result: { content: [{ type: 'text', text: errText('未知工具: ' + name) }], isError: true } });
    try { return send({ jsonrpc: '2.0', id, result: { content: [{ type: 'text', text: String(await fn(args)) }], isError: false } }); }
    catch (e) { return send({ jsonrpc: '2.0', id, result: { content: [{ type: 'text', text: errText(`${name} 执行异常: ${e && e.stack ? e.stack.split(/\r?\n/).slice(0, 4).join(' | ') : e}`) }], isError: true } }); }
  }
  send({ jsonrpc: '2.0', id, error: { code: -32601, message: 'Method not found: ' + method } });
}
let buffer = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', chunk => {
  buffer += chunk;
  let nl;
  while ((nl = buffer.indexOf('\n')) >= 0) {
    const line = buffer.slice(0, nl).trim();
    buffer = buffer.slice(nl + 1);
    if (!line) continue;
    let msg; try { msg = JSON.parse(line); } catch { continue; }
    if (!msg || typeof msg !== 'object') continue;
    Promise.resolve(handleRequest(msg)).catch(e => {
      process.stderr.write(`[wb-context] handler error: ${e && e.stack ? e.stack : e}\n`);
      if (msg.id !== undefined && msg.id !== null) send({ jsonrpc: '2.0', id: msg.id, error: { code: -32603, message: String(e && e.message || e) } });
    });
  }
});
process.stdin.on('end', () => { try { db.close(); } catch {} process.exit(0); });
process.stdout.on('error', () => process.exit(0));
