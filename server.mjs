#!/usr/bin/env node
/**
 * wb-context-mode v1.0.0 — WorkBuddy 版 Context Mode
 * ------------------------------------------------------------------
 * 本地、零外部依赖的 MCP server（stdio, newline-delimited JSON-RPC）。
 * 思路: 大输出不进上下文窗口 —— 在本地子进程跑代码/抓网页/索引文件,
 * 全文写入本地 SQLite FTS5 (trigram), 只把「首尾若干行 + 统计 + session id」
 * 放回给 agent, 之后用 wb_search / wb_read 按需取。
 *
 * 运行: node server.mjs  (需要 Node >= 22.5, 内置 node:sqlite; 推荐 Node 24)
 * 数据: ~/.workbuddy/wb-context/context.db (可用 WBCTX_DB 覆盖)
 */
import { DatabaseSync } from 'node:sqlite';
import { spawn, spawnSync } from 'node:child_process';
import {
  mkdirSync, writeFileSync, readFileSync, statSync, readdirSync, rmSync, mkdtempSync,
} from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { join, dirname, resolve } from 'node:path';
import { randomBytes } from 'node:crypto';

const VERSION = '1.0.0';
const SERVER_NAME = 'wb-context-mode';
const DB_PATH = process.env.WBCTX_DB || join(homedir(), '.workbuddy', 'wb-context', 'context.db');

const MAX_CAPTURE_BYTES = 8 * 1024 * 1024;   // 每个流最多捕获 8 MB
const MAX_LINE_CHARS = 2000;                 // 入索引的单行上限
const MAX_RETURN_CHARS = 12000;              // 单次工具回包给上下文的字符上限
const CHUNK_LINES = 40;                      // FTS 分块行数
const SKIP_DIRS = new Set([
  'node_modules', '.git', '.svn', '.hg', 'dist', 'build', 'out', '__pycache__',
  '.venv', 'venv', '.idea', '.vscode', '.next', '.nuxt', 'target', 'coverage',
  '.cache', '.workbuddy',
]);

// ---------------------------------------------------------------- helpers
const clamp = (n, lo, hi) => Math.min(hi, Math.max(lo, n));
const int = (v, d) => { const n = Number.parseInt(v, 10); return Number.isFinite(n) ? n : d; };
const nowSql = () => new Date().toISOString().slice(0, 19).replace('T', ' ');
const newSessionId = () => 'ses_' + Date.now().toString(36) + randomBytes(3).toString('hex');

function fmtBytes(n) {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 / 1024).toFixed(2)} MB`;
}
function fmtMs(ms) { return ms < 1000 ? `${ms}ms` : `${(ms / 1000).toFixed(2)}s`; }
function truncLine(s, n) {
  const t = String(s).replace(/\t/g, '  ');
  return t.length > n ? t.slice(0, n) + ' …[行已截断]' : t;
}
function normPath(p) {
  try { return resolve(p).replace(/\\/g, '/').replace(/\/+$/, ''); }
  catch { return String(p).replace(/\\/g, '/'); }
}
function currentWorkspace() {
  return normPath(process.env.CODEBUDDY_PROJECT_DIR || process.env.CLAUDE_PROJECT_DIR || process.cwd());
}
function resolveCwd(cwd) {
  const target = cwd ? resolve(cwd) : (process.env.CODEBUDDY_PROJECT_DIR || process.cwd());
  try { if (statSync(target).isDirectory()) return target; } catch {}
  return process.cwd();
}
function errText(msg) { return `[wb-context 错误] ${msg}`; }

// ---------------------------------------------------------------- database
mkdirSync(dirname(DB_PATH), { recursive: true });
const db = new DatabaseSync(DB_PATH);
db.exec(`
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
CREATE TABLE IF NOT EXISTS sessions (
  id TEXT PRIMARY KEY,
  workspace TEXT NOT NULL,
  kind TEXT NOT NULL,
  language TEXT,
  label TEXT,
  code TEXT,
  exit_code INTEGER,
  duration_ms INTEGER,
  stdout_bytes INTEGER DEFAULT 0,
  stderr_bytes INTEGER DEFAULT 0,
  total_lines INTEGER DEFAULT 0,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessions_ws ON sessions(workspace, kind);
CREATE TABLE IF NOT EXISTS chunks (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT NOT NULL,
  stream TEXT NOT NULL,
  line_start INTEGER NOT NULL,
  line_end INTEGER NOT NULL,
  content TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_chunks_session ON chunks(session_id, stream, line_start);
CREATE VIRTUAL TABLE IF NOT EXISTS chunks_fts USING fts5(content, tokenize='trigram');
CREATE TRIGGER IF NOT EXISTS chunks_ai AFTER INSERT ON chunks BEGIN
  INSERT INTO chunks_fts(rowid, content) VALUES (new.id, new.content);
END;
CREATE TRIGGER IF NOT EXISTS chunks_ad AFTER DELETE ON chunks BEGIN
  DELETE FROM chunks_fts WHERE rowid = old.id;
END;
CREATE TABLE IF NOT EXISTS counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL DEFAULT 0);
`);

function bumpCounter(name, by = 1) {
  try {
    db.prepare('INSERT INTO counters(name, value) VALUES (?, ?) ON CONFLICT(name) DO UPDATE SET value = value + ?').run(name, by, by);
  } catch {}
}

// ---------------------------------------------------------------- storage
const stmtInsertSession = db.prepare(`INSERT INTO sessions
  (id, workspace, kind, language, label, code, exit_code, duration_ms, stdout_bytes, stderr_bytes, total_lines, created_at)
  VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
const stmtInsertChunk = db.prepare(
  'INSERT INTO chunks (session_id, stream, line_start, line_end, content) VALUES (?, ?, ?, ?, ?)'
);

/** 把文本按行切块写入 chunks(触发器同步 FTS5)，返回行数 */
function storeOutput(sessionId, stream, text) {
  const raw = String(text).split(/\r?\n/);
  if (raw.length && raw[raw.length - 1] === '') raw.pop();
  const lineCount = raw.length;
  if (!lineCount) return 0;
  db.exec('BEGIN');
  try {
    for (let i = 0; i < raw.length; i += CHUNK_LINES) {
      const block = raw.slice(i, i + CHUNK_LINES).map(l => (l.length > MAX_LINE_CHARS ? l.slice(0, MAX_LINE_CHARS) : l));
      stmtInsertChunk.run(sessionId, stream, i + 1, i + block.length, block.join('\n'));
    }
    db.exec('COMMIT');
  } catch (e) {
    try { db.exec('ROLLBACK'); } catch {}
    throw e;
  }
  return lineCount;
}

function createSession(row) {
  stmtInsertSession.run(
    row.id, row.workspace, row.kind, row.language ?? null, row.label ?? null,
    row.code ? String(row.code).slice(0, 2000) : null,
    row.exit_code ?? null, row.duration_ms ?? null,
    row.stdout_bytes ?? 0, row.stderr_bytes ?? 0, row.total_lines ?? 0, nowSql()
  );
}

function deleteSessions(ids) {
  const delChunks = db.prepare('DELETE FROM chunks WHERE session_id = ?');
  const delSess = db.prepare('DELETE FROM sessions WHERE id = ?');
  db.exec('BEGIN');
  try {
    for (const id of ids) { delChunks.run(id); delSess.run(id); }
    db.exec('COMMIT');
  } catch (e) { try { db.exec('ROLLBACK'); } catch {} throw e; }
  return ids.length;
}

// ---------------------------------------------------------------- subprocess
function killTree(child) {
  if (!child || !child.pid) return;
  try {
    if (process.platform === 'win32') {
      spawn('taskkill', ['/PID', String(child.pid), '/T', '/F'], { windowsHide: true, stdio: 'ignore' });
    } else child.kill('SIGKILL');
  } catch {}
  try { child.kill('SIGKILL'); } catch {}
}

/** 运行子进程并捕获 stdout/stderr（有上限，防炸内存） */
function runProcess(cmd, args, { cwd, timeoutMs, input }) {
  return new Promise(resolveP => {
    const out = {
      stdout: '', stderr: '', stdoutBytes: 0, stderrBytes: 0,
      truncated: false, timedOut: false, exitCode: null, signal: null, error: null,
    };
    let child;
    try {
      child = spawn(cmd, args, { cwd, windowsHide: true, env: { ...process.env }, stdio: ['pipe', 'pipe', 'pipe'] });
    } catch (e) { out.error = e.message || String(e); return resolveP(out); }

    let finished = false;
    const outBufs = [], errBufs = [];
    let outLen = 0, errLen = 0;

    const finish = () => {
      if (finished) return;
      finished = true;
      clearTimeout(timer);
      out.stdout = Buffer.concat(outBufs).toString('utf8');
      out.stderr = Buffer.concat(errBufs).toString('utf8');
      out.stdoutBytes = outLen; out.stderrBytes = errLen;
      resolveP(out);
    };
    const timer = setTimeout(() => {
      out.timedOut = true;
      killTree(child);
      // 兜底：若 1.5s 后 close 还没来，强制收尾
      setTimeout(() => { if (!finished) finish(); }, 1500);
    }, timeoutMs);

    child.stdout.on('data', d => {
      if (outLen >= MAX_CAPTURE_BYTES) { out.truncated = true; return; }
      outBufs.push(d); outLen += d.length;
    });
    child.stderr.on('data', d => {
      if (errLen >= MAX_CAPTURE_BYTES) { out.truncated = true; return; }
      errBufs.push(d); errLen += d.length;
    });
    child.on('error', e => { out.error = e.message || String(e); finish(); });
    child.on('close', (code, signal) => { out.exitCode = code; out.signal = signal; finish(); });

    if (input != null) {
      try { child.stdin.write(input); child.stdin.end(); } catch {}
    } else {
      try { child.stdin.end(); } catch {}
    }
  });
}

function normalizeLang(l) {
  const x = String(l || 'javascript').toLowerCase();
  if (['javascript', 'js', 'node', 'mjs'].includes(x)) return 'javascript';
  if (['python', 'py', 'python3'].includes(x)) return 'python';
  if (['shell', 'bash', 'sh', 'cmd'].includes(x)) return 'shell';
  return x;
}

async function runScript(language, code, { cwd, timeoutMs }) {
  const lang = normalizeLang(language);
  let tmp = null;
  try {
    if (lang === 'javascript') {
      tmp = mkdtempSync(join(tmpdir(), 'wbctx-'));
      const f = join(tmp, 'script.mjs');
      writeFileSync(f, code, 'utf8');
      return await runProcess(process.execPath, [f], { cwd, timeoutMs });
    }
    if (lang === 'python') {
      tmp = mkdtempSync(join(tmpdir(), 'wbctx-'));
      const f = join(tmp, 'script.py');
      writeFileSync(f, code, 'utf8');
      return await runProcess(process.env.WBCTX_PYTHON || 'python', [f], { cwd, timeoutMs });
    }
    if (lang === 'shell') {
      if (process.platform === 'win32' && !process.env.WBCTX_SHELL) {
        return await runProcess('bash', ['-c', code], { cwd, timeoutMs });
      }
      return await runProcess(process.env.WBCTX_SHELL || 'bash', ['-c', code], { cwd, timeoutMs });
    }
    return {
      stdout: '', stderr: '', stdoutBytes: 0, stderrBytes: 0, truncated: false,
      timedOut: false, exitCode: null, signal: null,
      error: `不支持的语言 "${language}"（可用: javascript / python / shell）`,
    };
  } finally {
    if (tmp) { try { rmSync(tmp, { recursive: true, force: true }); } catch {} }
  }
}

// ---------------------------------------------------------------- reply builder
function blockLines(lines, title, arr, startNo, maxChars = 300) {
  lines.push(`── ${title} ──`);
  for (let i = 0; i < arr.length; i++) lines.push(`${startNo + i}: ${truncLine(arr[i], maxChars)}`);
}
function capReply(text) {
  if (text.length <= MAX_RETURN_CHARS) return text;
  return text.slice(0, MAX_RETURN_CHARS) + '\n…[回包超过 12000 字符已截断；完整内容在索引里，用 wb_search / wb_read 取]';
}

function buildExecReply({ sid, lang, label, r, dur, outLineCount, errLineCount, headLines, tailLines }) {
  const L = [];
  const tag = label ? ` label="${label}"` : '';
  L.push(`session=${sid} language=${lang}${tag} exit=${r.exitCode} ${fmtMs(dur)}${r.timedOut ? ' · 已超时终止' : ''}${r.error ? ' · 启动失败: ' + r.error : ''}`);
  L.push(`stdout ${outLineCount} 行 / ${fmtBytes(r.stdoutBytes)} · stderr ${errLineCount} 行 / ${fmtBytes(r.stderrBytes)} · 全文已入 FTS5 索引${r.truncated ? ' · ⚠ 输出超过 8MB 上限，超出部分未捕获' : ''}`);

  const so = r.stdout ? r.stdout.split(/\r?\n/) : [];
  if (so.length && so[so.length - 1] === '') so.pop();
  if (so.length) {
    const head = Math.min(headLines, so.length);
    const tail = Math.min(tailLines, Math.max(0, so.length - head));
    blockLines(L, `stdout 头部 ${head}/${so.length} 行`, so.slice(0, head), 1);
    if (tail > 0) blockLines(L, `stdout 尾部 ${tail}/${so.length} 行`, so.slice(so.length - tail), so.length - tail + 1);
    if (so.length > head + tail) L.push(`… 省略 ${so.length - head - tail} 行（在索引里）`);
  }

  const se = r.stderr ? r.stderr.split(/\r?\n/) : [];
  if (se.length && se[se.length - 1] === '') se.pop();
  if (se.length) {
    const n = Math.min(se.length, 10);
    blockLines(L, `stderr ${n}/${se.length} 行`, se.slice(0, n), 1);
    if (se.length > n) L.push(`… stderr 还有 ${se.length - n} 行（在索引里）`);
  }

  if (outLineCount + errLineCount > headLines + tailLines) {
    L.push(`[检索] wb_search(query="关键词", session_id="${sid}")  ·  [分段读] wb_read(session_id="${sid}", offset=1, limit=100)`);
  }
  return capReply(L.join('\n'));
}

// ---------------------------------------------------------------- tools
async function toolExecute(args) {
  const code = String(args.code ?? '');
  if (!code.trim()) return errText('code 不能为空');
  const lang = normalizeLang(args.language || 'javascript');
  const timeoutMs = clamp(int(args.timeout_ms, 60000), 1000, 600000);
  const headLines = clamp(int(args.head_lines, 12), 0, 100);
  const tailLines = clamp(int(args.tail_lines, 8), 0, 100);
  const cwd = resolveCwd(args.cwd);
  const ws = currentWorkspace();
  const sid = newSessionId();
  const label = args.label ? String(args.label).slice(0, 120) : null;

  const t0 = Date.now();
  const r = await runScript(lang, code, { cwd, timeoutMs });
  const dur = Date.now() - t0;

  const outLineCount = storeOutput(sid, 'stdout', r.stdout);
  const errLineCount = storeOutput(sid, 'stderr', r.stderr);
  createSession({
    id: sid, workspace: ws, kind: 'execute', language: lang, label, code,
    exit_code: r.exitCode, duration_ms: dur, stdout_bytes: r.stdoutBytes,
    stderr_bytes: r.stderrBytes, total_lines: outLineCount + errLineCount,
  });
  bumpCounter('execute');

  return buildExecReply({ sid, lang, label, r, dur, outLineCount, errLineCount, headLines, tailLines });
}

async function toolBatch(args) {
  const cmds = Array.isArray(args.commands) ? args.commands.slice(0, 20) : [];
  if (!cmds.length) return errText('commands 需为非空数组，每项 {language?, code, label?, timeout_ms?}');
  const ws = currentWorkspace();
  const L = [];
  let ok = 0, fail = 0;
  let idx = 0;
  for (const c of cmds) {
    idx++;
    const code = String(c.code ?? '');
    if (!code.trim()) { L.push(`[${idx}] 跳过：code 为空`); continue; }
    const lang = normalizeLang(c.language || 'javascript');
    const timeoutMs = clamp(int(c.timeout_ms, 60000), 1000, 600000);
    const label = c.label ? String(c.label).slice(0, 80) : null;
    const sid = newSessionId();
    const t0 = Date.now();
    const r = await runScript(lang, code, { cwd: resolveCwd(args.cwd), timeoutMs });
    const dur = Date.now() - t0;
    const ol = storeOutput(sid, 'stdout', r.stdout);
    const el = storeOutput(sid, 'stderr', r.stderr);
    createSession({
      id: sid, workspace: ws, kind: 'batch', language: lang, label, code,
      exit_code: r.exitCode, duration_ms: dur, stdout_bytes: r.stdoutBytes,
      stderr_bytes: r.stderrBytes, total_lines: ol + el,
    });
    bumpCounter('batch');
    const passed = r.exitCode === 0 && !r.error && !r.timedOut;
    if (passed) ok++; else fail++;
    const firstOut = (r.stdout.split(/\r?\n/).find(l => l.trim()) || '').trim();
    let line = `[${idx}] ${label ? `"${label}" ` : ''}exit=${r.exitCode}${r.timedOut ? ' 超时' : ''}${r.error ? ' ' + r.error : ''} · ${ol} 行/${fmtBytes(r.stdoutBytes)}${el ? ` · stderr ${el} 行` : ''} · ${fmtMs(dur)} → session=${sid}`;
    if (firstOut) line += ` · 首行: ${truncLine(firstOut, 120)}`;
    L.push(line);
    if (!passed) {
      const sLines = r.stderr.split(/\r?\n/).filter(l => l.trim()).slice(0, 4);
      for (const s of sLines) L.push(`      stderr: ${truncLine(s, 160)}`);
    }
  }
  const header = `wb_batch · ${ok + fail} 条完成（成功 ${ok} / 失败 ${fail}）`;
  return capReply([header, ...L].join('\n'));
}

function decodeEntities(s) {
  return s.replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"').replace(/&#39;/g, "'")
    .replace(/&#(\d+);/g, (m, n) => { try { return String.fromCodePoint(+n); } catch { return m; } })
    .replace(/&#x([0-9a-f]+);/gi, (m, n) => { try { return String.fromCodePoint(parseInt(n, 16)); } catch { return m; } });
}
function htmlToText(html) {
  let s = String(html);
  s = s.replace(/<script[\s\S]*?<\/script>/gi, ' ').replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<noscript[\s\S]*?<\/noscript>/gi, ' ').replace(/<svg[\s\S]*?<\/svg>/gi, ' ')
    .replace(/<br\s*\/?>/gi, '\n').replace(/<\/(p|div|li|h[1-6]|tr|section|article|header|footer|pre|table|ul|ol)>/gi, '\n')
    .replace(/<[^>]+>/g, ' ');
  s = decodeEntities(s);
  return s.replace(/[ \t\f\v\u00a0]+/g, ' ').replace(/ *\n */g, '\n').replace(/\n{3,}/g, '\n\n').trim();
}

async function toolFetch(args) {
  const url = String(args.url ?? '').trim();
  if (!/^https?:\/\//i.test(url)) return errText('url 需为 http(s) 链接');
  const timeoutMs = clamp(int(args.timeout_ms, 20000), 1000, 120000);
  const extract = args.extract !== false;
  const headLines = clamp(int(args.head_lines, 12), 0, 100);
  const ws = currentWorkspace();
  const sid = newSessionId();

  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  const t0 = Date.now();
  let resp, buf;
  try {
    resp = await fetch(url, {
      signal: ctrl.signal, redirect: 'follow',
      headers: { 'user-agent': `wb-context-mode/${VERSION}`, accept: '*/*' },
    });
    buf = Buffer.from(await resp.arrayBuffer());
  } catch (e) {
    clearTimeout(timer);
    return errText(`抓取失败: ${e.message || e}。可改用 wb_execute(language="shell", code="curl -sL -o out.html '${url}'") 再用 wb_index 索引。`);
  }
  clearTimeout(timer);
  const dur = Date.now() - t0;
  const ct = resp.headers.get('content-type') || '';
  let text = buf.toString('utf8');
  let title = '';
  if (extract && /html/i.test(ct)) {
    const m = text.match(/<title[^>]*>([\s\S]*?)<\/title>/i);
    if (m) title = decodeEntities(m[1].replace(/\s+/g, ' ').trim()).slice(0, 200);
    text = htmlToText(text);
  }
  const lineCount = storeOutput(sid, 'content', text);
  const bytes = Buffer.byteLength(text, 'utf8');
  createSession({
    id: sid, workspace: ws, kind: 'fetch', language: null, label: url.slice(0, 300),
    code: null, exit_code: resp.status, duration_ms: dur,
    stdout_bytes: bytes, stderr_bytes: 0, total_lines: lineCount,
  });
  bumpCounter('fetch');

  const all = text.split(/\r?\n/);
  const head = all.slice(0, headLines);
  const L = [];
  L.push(`session=${sid} status=${resp.status} ${fmtMs(dur)} · ${fmtBytes(bytes)} / ${lineCount} 行${title ? ` · 标题: ${title}` : ''}`);
  L.push(`content-type: ${ct || '(none)'}${extract && /html/i.test(ct) ? ' · 已提取正文文本' : ''} · 全文已入 FTS5 索引`);
  if (head.length) blockLines(L, `正文头部 ${head.length}/${all.length} 行`, head, 1);
  if (all.length > head.length) {
    L.push(`… 省略 ${all.length - head.length} 行`);
    L.push(`[检索] wb_search(query="关键词", session_id="${sid}")  ·  [分段读] wb_read(session_id="${sid}", stream="content", offset=1, limit=100)`);
  }
  return capReply(L.join('\n'));
}

function escLike(s) { return String(s).replace(/[\\%_]/g, m => '\\' + m); }

function toolSearch(args) {
  const query = String(args.query ?? '').trim();
  if (!query) return errText('query 不能为空');
  const limit = clamp(int(args.limit, 5), 1, 30);
  const sid = args.session_id ? String(args.session_id) : null;
  const all = Boolean(args.all_workspaces);
  const ws = currentWorkspace();
  const terms = query.split(/\s+/).filter(Boolean);

  let rows = [];
  let mode = 'fts';
  const canFts = terms.length > 0 && terms.every(t => t.length >= 3);
  if (canFts) {
    try {
      const q = terms.map(t => '"' + t.replace(/"/g, '""') + '"').join(' AND ');
      const conds = ['chunks_fts MATCH ?'];
      const params = [q];
      if (sid) { conds.push('c.session_id = ?'); params.push(sid); }
      if (!all) { conds.push('s.workspace = ?'); params.push(ws); }
      const sql = `SELECT c.session_id AS sid, c.stream AS stream, c.line_start AS ls, c.line_end AS le,
                          snippet(chunks_fts, 0, '⟦', '⟧', '…', 16) AS snip
                   FROM chunks_fts
                   JOIN chunks c ON c.id = chunks_fts.rowid
                   JOIN sessions s ON s.id = c.session_id
                   WHERE ${conds.join(' AND ')}
                   ORDER BY rank LIMIT ?`;
      rows = db.prepare(sql).all(...params, limit).map(r => ({
        sid: r.sid, stream: r.stream, ls: r.ls, le: r.le,
        snip: String(r.snip).replace(/\s*\n\s*/g, ' ⏎ ').slice(0, 320),
      }));
    } catch { rows = []; }
  }
  if (!rows.length) {
    mode = 'like';
    const conds = ["c.content LIKE ? ESCAPE '\\'"];
    const params = ['%' + escLike(query) + '%'];
    if (sid) { conds.push('c.session_id = ?'); params.push(sid); }
    if (!all) { conds.push('s.workspace = ?'); params.push(ws); }
    const sql = `SELECT c.session_id AS sid, c.stream AS stream, c.line_start AS ls, c.line_end AS le, c.content AS content
                 FROM chunks c JOIN sessions s ON s.id = c.session_id
                 WHERE ${conds.join(' AND ')} LIMIT ?`;
    rows = db.prepare(sql).all(...params, limit).map(r => {
      const low = r.content.toLowerCase();
      const i = low.indexOf(query.toLowerCase());
      const from = Math.max(0, i - 90), to = Math.min(r.content.length, i + query.length + 130);
      const snip = (from > 0 ? '…' : '') + r.content.slice(from, i) + '⟦' + r.content.slice(i, i + query.length) + '⟧' + r.content.slice(i + query.length, to) + (to < r.content.length ? '…' : '');
      return { sid: r.sid, stream: r.stream, ls: r.ls, le: r.le, snip: snip.replace(/\s*\n\s*/g, ' ⏎ ').slice(0, 320) };
    });
  }
  bumpCounter('search');

  if (!rows.length) {
    return `wb_search "${query}" · 0 条匹配（${all ? '全部 workspace' : 'workspace=' + ws}，已试 FTS5 trigram${mode === 'like' ? '+LIKE' : ''}）\n换个关键词；或 wb_read 直接看 session；或 wb_execute 重跑产生输出。`;
  }
  const L = [`wb_search "${query}" · ${rows.length} 条匹配（${mode === 'fts' ? 'FTS5 trigram' : 'LIKE 子串'}，${all ? '全部 workspace' : 'workspace=' + ws}）`];
  rows.forEach((r, i) => {
    L.push(`#${i + 1} session=${r.sid} ${r.stream} 行${r.ls}-${r.le}`);
    L.push(`   ${r.snip}`);
  });
  L.push(`[读原处] wb_read(session_id="…", stream="…", offset=行号, limit=100)`);
  return capReply(L.join('\n'));
}

function toolRead(args) {
  const sid = String(args.session_id ?? '').trim();
  if (!sid) return errText('session_id 不能为空');
  const sess = db.prepare('SELECT id, kind, label FROM sessions WHERE id = ?').get(sid);
  if (!sess) return errText(`找不到 session "${sid}"（可能已被 wb_purge 清理）`);
  const stream = String(args.stream || (sess.kind === 'fetch' ? 'content' : 'stdout'));
  const offset = Math.max(1, int(args.offset, 1));
  const limit = clamp(int(args.limit, 100), 1, 400);

  const chunks = db.prepare('SELECT content FROM chunks WHERE session_id = ? AND stream = ? ORDER BY line_start').all(sid, stream);
  if (!chunks.length) return errText(`session ${sid} 的 stream "${stream}" 没有内容（可用: stdout / stderr / content）`);
  const all = [];
  for (const c of chunks) all.push(...c.content.split('\n'));

  const start = Math.min(offset - 1, all.length);
  const slice = all.slice(start, start + limit);
  const L = [`session=${sid} stream=${stream} 行 ${start + 1}-${start + slice.length} / 共 ${all.length} 行${sess.label ? ` · ${String(sess.label).slice(0, 80)}` : ''}`];
  let chars = 0;
  let cut = false;
  for (let i = 0; i < slice.length; i++) {
    const line = `${start + i + 1}: ${truncLine(slice[i], 600)}`;
    if (chars + line.length > 10000) { cut = true; break; }
    L.push(line); chars += line.length + 1;
  }
  const consumed = L.length - 1;
  if (start + consumed < all.length) {
    L.push(`… 下一段: wb_read(session_id="${sid}", stream="${stream}", offset=${start + consumed + 1}, limit=${limit})${cut ? '（字符预算到了）' : ''}`);
  }
  bumpCounter('read');
  return capReply(L.join('\n'));
}

function collectFiles(paths, maxFiles, maxFileBytes) {
  const files = [], skipped = { binary: 0, tooBig: 0, missing: 0, overflow: 0 };
  const walk = (dir, depth) => {
    if (depth > 6) return;
    let ents; try { ents = readdirSync(dir, { withFileTypes: true }); } catch { return; }
    for (const e of ents) {
      if (files.length >= maxFiles) { skipped.overflow++; return; }
      const p = join(dir, e.name);
      if (e.isDirectory()) { if (!SKIP_DIRS.has(e.name)) walk(p, depth + 1); }
      else if (e.isFile()) handleFile(p);
    }
  };
  const handleFile = (p) => {
    let st;
    try { st = statSync(p); } catch { skipped.missing++; return; }
    if (st.size > maxFileBytes) { skipped.tooBig++; return; }
    if (p.length > 2000) { skipped.missing++; return; }
    if (st.size === 0) return;
    let buf;
    try { buf = readFileSync(p); } catch { skipped.missing++; return; }
    const probe = buf.subarray(0, 4096);
    if (probe.includes(0)) { skipped.binary++; return; }
    files.push({ path: p, text: buf.toString('utf8') });
  };
  for (const raw of paths) {
    if (files.length >= maxFiles) { skipped.overflow++; break; }
    let st; try { st = statSync(raw); } catch { skipped.missing++; continue; }
    if (st.isDirectory()) walk(raw, 0);
    else if (st.isFile()) handleFile(raw);
  }
  return { files, skipped };
}

function toolIndex(args) {
  const paths = Array.isArray(args.paths) ? args.paths.map(String) : (args.path ? [String(args.path)] : []);
  if (!paths.length) return errText('paths 需为非空数组（文件或目录路径）');
  const maxFiles = clamp(int(args.max_files, 200), 1, 1000);
  const maxFileKb = clamp(int(args.max_file_kb, 512), 1, 8192);
  const ws = currentWorkspace();
  const { files, skipped } = collectFiles(paths, maxFiles, maxFileKb * 1024);

  let totalBytes = 0, totalLines = 0;
  const L = [];
  for (const f of files) {
    const sid = newSessionId();
    const lines = storeOutput(sid, 'content', f.text);
    const bytes = Buffer.byteLength(f.text, 'utf8');
    totalBytes += bytes; totalLines += lines;
    createSession({
      id: sid, workspace: ws, kind: 'index', language: null, label: normPath(f.path),
      code: null, exit_code: 0, duration_ms: null,
      stdout_bytes: bytes, stderr_bytes: 0, total_lines: lines,
    });
    if (L.length < 30) L.push(`session=${sid} ${String(lines).padStart(5)} 行 ${String(fmtBytes(bytes)).padStart(9)}  ${normPath(f.path)}`);
    bumpCounter('indexFile');
  }
  const head = `wb_index · 已索引 ${files.length} 个文件 · ${fmtBytes(totalBytes)} / ${totalLines} 行` +
    `（跳过: 二进制 ${skipped.binary} · 超限 ${skipped.tooBig} · 不存在 ${skipped.missing}${skipped.overflow ? ` · 超出上限 ${skipped.overflow}` : ''}）`;
  const out = [head, ...L];
  if (files.length > 30) out.push(`… 另有 ${files.length - 30} 个文件已入索引未列出`);
  if (files.length) out.push(`[检索] wb_search(query="关键词", session_id="ses_…")  ·  全库: wb_search(query="关键词")`);
  return capReply(out.join('\n'));
}

function toolStats() {
  const ws = currentWorkspace();
  const rows = db.prepare(`SELECT kind, COUNT(*) n, COALESCE(SUM(stdout_bytes + stderr_bytes),0) bytes, COALESCE(SUM(total_lines),0) lines
                           FROM sessions WHERE workspace = ? GROUP BY kind`).all(ws);
  const total = rows.reduce((a, r) => ({ n: a.n + r.n, bytes: a.bytes + r.bytes, lines: a.lines + r.lines }), { n: 0, bytes: 0, lines: 0 });
  const counters = db.prepare('SELECT name, value FROM counters').all();
  let dbSize = 0;
  try { dbSize = statSync(DB_PATH).size; } catch {}
  try { dbSize += statSync(DB_PATH + '-wal').size; } catch {}

  const L = [];
  L.push(`wb-context · workspace=${ws}`);
  L.push(`sessions ${total.n} · 索引内容 ${fmtBytes(total.bytes)} / ${total.lines} 行 · db ${fmtBytes(dbSize)}`);
  for (const r of rows) L.push(`  ${r.kind}: ${r.n} 个 · ${fmtBytes(r.bytes)} · ${r.lines} 行`);
  if (counters.length) L.push('counters: ' + counters.map(c => `${c.name}=${c.value}`).join(' · '));
  L.push(`db: ${DB_PATH}`);
  return L.join('\n');
}

function toolPurge(args) {
  const scope = String(args.scope || 'workspace');
  let ids = [];
  if (scope === 'session') {
    const sid = String(args.session_id ?? '').trim();
    if (!sid) return errText('scope=session 需要 session_id');
    ids = db.prepare('SELECT id FROM sessions WHERE id = ?').all(sid).map(r => r.id);
  } else if (scope === 'all') {
    ids = db.prepare('SELECT id FROM sessions').all().map(r => r.id);
  } else if (scope === 'older') {
    const days = Math.max(1, int(args.older_than_days, 7));
    const cutoff = new Date(Date.now() - days * 86400000).toISOString().slice(0, 19).replace('T', ' ');
    ids = db.prepare('SELECT id FROM sessions WHERE created_at < ?').all(cutoff).map(r => r.id);
  } else {
    ids = db.prepare('SELECT id FROM sessions WHERE workspace = ?').all(currentWorkspace()).map(r => r.id);
  }
  const n = deleteSessions(ids);
  if (args.vacuum === true) { try { db.exec('VACUUM'); } catch {} }
  let dbSize = 0;
  try { dbSize = statSync(DB_PATH).size; } catch {}
  return `wb_purge scope=${scope} · 删除 ${n} 个 session · db 现在 ${fmtBytes(dbSize)}`;
}

function toolDoctor() {
  const L = [];
  L.push(`wb-context-mode v${VERSION} · ${SERVER_NAME}`);
  L.push(`node ${process.version} · ${process.platform} ${process.arch}`);
  try { L.push(`sqlite ${db.prepare('SELECT sqlite_version() v').get().v} · node:sqlite`); } catch (e) { L.push(`sqlite FAIL: ${e.message}`); }
  try {
    db.prepare('SELECT count(*) c FROM chunks_fts').get();
    L.push(`fts5 trigram: ok (chunks=${db.prepare('SELECT count(*) c FROM chunks').get().c}, fts=${db.prepare('SELECT count(*) c FROM chunks_fts').get().c})`);
  } catch (e) { L.push(`fts5 trigram FAIL: ${e.message}`); }
  const probe = (cmd, args) => {
    try {
      const r = spawnSync(cmd, args, { timeout: 4000, windowsHide: true, encoding: 'utf8' });
      if (r.error) return `${cmd}: 不可用 (${r.error.code || r.error.message})`;
      return `${cmd}: ${(r.stdout || r.stderr || '').split(/\r?\n/)[0].slice(0, 80)}`;
    } catch (e) { return `${cmd}: 不可用 (${e.message})`; }
  };
  L.push(probe('bash', ['--version']));
  L.push(probe(process.env.WBCTX_PYTHON || 'python', ['--version']));
  let dbSize = 0; try { dbSize = statSync(DB_PATH).size; } catch {}
  L.push(`db: ${DB_PATH} (${fmtBytes(dbSize)})`);
  L.push(`workspace: ${currentWorkspace()}`);
  L.push(`cwd: ${process.cwd()}`);
  return L.join('\n');
}

// ---------------------------------------------------------------- tool registry
const TOOLS = [
  {
    name: 'wb_execute',
    description: '在本地子进程跑代码（javascript / python / shell），stdout/stderr 全文写入本地 SQLite FTS5 索引，只把首尾若干行+统计放回上下文。适合输出可能很大或之后要反复检索的命令（日志分析、批量处理、解析大 JSON、跑脚本）。之后用 wb_search 搜关键词、wb_read 分段读全文。',
    inputSchema: {
      type: 'object',
      properties: {
        language: { type: 'string', enum: ['javascript', 'python', 'shell'], description: '语言，默认 javascript' },
        code: { type: 'string', description: '要执行的代码或 shell 命令' },
        label: { type: 'string', description: '可选标签，便于识别与统计' },
        cwd: { type: 'string', description: '工作目录，默认当前工作区' },
        timeout_ms: { type: 'integer', description: '超时毫秒，默认 60000，最大 600000' },
        head_lines: { type: 'integer', description: '回包保留 stdout 头部的行数，默认 12，最大 100' },
        tail_lines: { type: 'integer', description: '回包保留 stdout 尾部的行数，默认 8，最大 100' },
      },
      required: ['code'],
    },
  },
  {
    name: 'wb_batch',
    description: '顺序执行多条命令/脚本（最多 20 条），每条输出都全文入索引，只回每条的紧凑摘要（exit code、行数/字节、首行、失败时的 stderr 头几行）。适合一次跑多条 grep/检查命令而不炸上下文。',
    inputSchema: {
      type: 'object',
      properties: {
        commands: {
          type: 'array',
          description: '命令列表，每项 {language?, code, label?, timeout_ms?}',
          items: {
            type: 'object',
            properties: {
              language: { type: 'string', enum: ['javascript', 'python', 'shell'] },
              code: { type: 'string' },
              label: { type: 'string' },
              timeout_ms: { type: 'integer' },
            },
            required: ['code'],
          },
        },
        cwd: { type: 'string', description: '工作目录，默认当前工作区' },
      },
      required: ['commands'],
    },
  },
  {
    name: 'wb_fetch',
    description: '抓取 http(s) URL，全文（HTML 自动提取正文文本）入 FTS5 索引，只回状态码、标题、大小和头部若干行。之后用 wb_search / wb_read 检索正文。',
    inputSchema: {
      type: 'object',
      properties: {
        url: { type: 'string', description: 'http(s) 链接' },
        extract: { type: 'boolean', description: 'HTML 是否转正文文本，默认 true' },
        timeout_ms: { type: 'integer', description: '超时毫秒，默认 20000' },
        head_lines: { type: 'integer', description: '回包保留的头部行数，默认 12' },
      },
      required: ['url'],
    },
  },
  {
    name: 'wb_search',
    description: '在本地 FTS5 索引里全文检索（trigram，中英文子串均可，词长 <3 时回退 LIKE）。返回命中片段 + session_id + 行号，用 wb_read 看上下文。',
    inputSchema: {
      type: 'object',
      properties: {
        query: { type: 'string', description: '关键词，空格分隔为 AND' },
        limit: { type: 'integer', description: '最多返回条数，默认 5，最大 30' },
        session_id: { type: 'string', description: '只在该 session 内搜' },
        all_workspaces: { type: 'boolean', description: '默认 false，只搜当前 workspace' },
      },
      required: ['query'],
    },
  },
  {
    name: 'wb_read',
    description: '按行号区间读取某个 session 的输出（stdout / stderr / content），是 wb_search 命中后的配套读取工具。',
    inputSchema: {
      type: 'object',
      properties: {
        session_id: { type: 'string', description: 'session id（如 ses_xxx）' },
        stream: { type: 'string', enum: ['stdout', 'stderr', 'content'], description: '默认 stdout（fetch/index 为 content）' },
        offset: { type: 'integer', description: '起始行号（1-based），默认 1' },
        limit: { type: 'integer', description: '最多行数，默认 100，最大 400' },
      },
      required: ['session_id'],
    },
  },
  {
    name: 'wb_index',
    description: '把指定文件或目录的文本内容索引进 FTS5（跳过二进制、超限文件和 node_modules/.git 等目录），每个文件一个 session，之后可 wb_search 检索。适合先索引大日志/文档/代码库再搜，而不是整文件读进上下文。',
    inputSchema: {
      type: 'object',
      properties: {
        paths: { type: 'array', items: { type: 'string' }, description: '文件或目录路径列表' },
        max_files: { type: 'integer', description: '最多索引文件数，默认 200，最大 1000' },
        max_file_kb: { type: 'integer', description: '单文件大小上限 KB，默认 512' },
      },
      required: ['paths'],
    },
  },
  {
    name: 'wb_stats',
    description: '查看当前 workspace 的索引统计：session 数、已索引字节/行数、数据库大小、工具调用计数。',
    inputSchema: { type: 'object', properties: {} },
  },
  {
    name: 'wb_purge',
    description: '清理索引：scope=workspace（默认，当前工作区全部）| session（指定 session_id）| older（older_than_days 天前）| all（全部）。可加 vacuum=true 回收磁盘。',
    inputSchema: {
      type: 'object',
      properties: {
        scope: { type: 'string', enum: ['workspace', 'session', 'older', 'all'], description: '默认 workspace' },
        session_id: { type: 'string' },
        older_than_days: { type: 'integer' },
        vacuum: { type: 'boolean' },
      },
    },
  },
  {
    name: 'wb_doctor',
    description: '自检：node/sqlite 版本、FTS5 trigram 是否可用、bash/python 探测、数据库路径与大小、workspace。',
    inputSchema: { type: 'object', properties: {} },
  },
];

const HANDLERS = {
  wb_execute: toolExecute,
  wb_batch: toolBatch,
  wb_fetch: toolFetch,
  wb_search: toolSearch,
  wb_read: toolRead,
  wb_index: toolIndex,
  wb_stats: toolStats,
  wb_purge: toolPurge,
  wb_doctor: toolDoctor,
};

// ---------------------------------------------------------------- MCP stdio
function send(msg) {
  try { process.stdout.write(JSON.stringify(msg) + '\n'); } catch {}
}

async function handleRequest(msg) {
  const { id, method, params } = msg;
  const isNotification = id === undefined || id === null;

  if (method === 'initialize') {
    const version = (params && params.protocolVersion) || '2025-06-18';
    return send({
      jsonrpc: '2.0', id,
      result: {
        protocolVersion: version,
        capabilities: { tools: { listChanged: false } },
        serverInfo: { name: SERVER_NAME, version: VERSION },
      },
    });
  }
  if (method === 'notifications/initialized' || method === 'initialized') return;
  if (isNotification) return; // 其他通知不回

  if (method === 'ping') return send({ jsonrpc: '2.0', id, result: {} });

  if (method === 'tools/list') {
    return send({ jsonrpc: '2.0', id, result: { tools: TOOLS } });
  }

  if (method === 'tools/call') {
    const name = params && params.name;
    const args = (params && params.arguments) || {};
    const fn = HANDLERS[name];
    if (!fn) {
      return send({ jsonrpc: '2.0', id, result: { content: [{ type: 'text', text: errText('未知工具: ' + name) }], isError: true } });
    }
    try {
      const text = await fn(args);
      return send({ jsonrpc: '2.0', id, result: { content: [{ type: 'text', text: String(text) }], isError: false } });
    } catch (e) {
      return send({ jsonrpc: '2.0', id, result: { content: [{ type: 'text', text: errText(`${name} 执行异常: ${e && e.stack ? e.stack.split(/\r?\n/).slice(0, 4).join(' | ') : e}`) }], isError: true } });
    }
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
    let msg;
    try { msg = JSON.parse(line); } catch { continue; }
    if (!msg || typeof msg !== 'object') continue;
    Promise.resolve(handleRequest(msg)).catch(e => {
      process.stderr.write(`[wb-context] handler error: ${e && e.stack ? e.stack : e}\n`);
      if (msg.id !== undefined && msg.id !== null) {
        send({ jsonrpc: '2.0', id: msg.id, error: { code: -32603, message: String(e && e.message || e) } });
      }
    });
  }
});
process.stdin.on('end', () => { try { db.close(); } catch {} process.exit(0); });
process.stdout.on('error', () => process.exit(0));
