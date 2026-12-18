// Node.js standard library only. Desktop app bridge is version-dependent.
'use strict';
const fs = require('node:fs');
const path = require('node:path');
const net = require('node:net');
const crypto = require('node:crypto');
const os = require('node:os');

const PROMPT = '额度现已允许重试。请检查本会话原任务的进度，从上次额度耗尽中断处继续，按原要求执行并验证直至完成。保留原有授权和确认节点；若任务已经完成，请直接结束，不重复执行。';
const codexDataDir = process.env.CODEX_HOME || path.join(os.homedir(), '.codex');
const STORE = path.join(__dirname, 'watch-state.json');
const LOG = path.join(__dirname, 'watch.log');
const CONTROL_PIPE = '\\\\.\\pipe\\codex-quota-watch-' + crypto.createHash('sha256').update(codexDataDir).digest('hex').slice(0, 16);

function log(message) {
  const line = `${new Date().toLocaleString('zh-CN', { hour12: false })} ${message}`;
  console.log(line);
  if (fs.existsSync(LOG) && fs.statSync(LOG).size > 2 * 1024 * 1024)
    fs.renameSync(LOG, LOG + '.old');
  fs.appendFileSync(LOG, line + os.EOL, 'utf8');
}

function callerCandidates() {
  const ids = [process.env.CODEX_THREAD_ID];
  const index = path.join(codexDataDir, 'session_index.jsonl');
  if (fs.existsSync(index)) {
    for (const line of fs.readFileSync(index, 'utf8').split('\n').reverse()) {
      try { ids.push(JSON.parse(line).id); } catch { /* Ignore a partial index line. */ }
    }
  }
  return [...new Set(ids.filter(id => typeof id === 'string' && /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(id)))].slice(0, 12);
}

class Bridge {
  constructor(pipe) { this.pipe = pipe; this.seq = 0; this.pending = new Map(); }
  async connect() {
    this.socket = net.createConnection(this.pipe);
    this.buffer = Buffer.alloc(0);
    this.socket.on('data', chunk => {
      this.buffer = Buffer.concat([this.buffer, chunk]);
      while (this.buffer.length >= 4) {
        const size = this.buffer.readUInt32LE();
        if (size > 32 * 1024 * 1024) { this.socket.destroy(new Error('接口数据过大')); return; }
        if (this.buffer.length < size + 4) return;
        let reply;
        try { reply = JSON.parse(this.buffer.subarray(4, size + 4).toString('utf8')); }
        catch { this.socket.destroy(new Error('接口返回无效JSON')); return; }
        this.buffer = this.buffer.subarray(size + 4);
        const waiting = this.pending.get(reply.id);
        if (!waiting) continue;
        this.pending.delete(reply.id);
        clearTimeout(waiting.timer);
        if (reply.error) waiting.reject(new Error(reply.error.message));
        else waiting.resolve(reply.result);
      }
    });
    const fail = error => {
      for (const w of this.pending.values()) { clearTimeout(w.timer); w.reject(error); }
      this.pending.clear();
    };
    this.socket.on('error', fail);
    this.socket.on('close', () => fail(new Error('Codex接口连接已关闭')));
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => { this.socket.destroy(); reject(new Error('连接超时')); }, 5000);
      this.socket.once('connect', () => { clearTimeout(timer); resolve(); });
      this.socket.once('error', error => { clearTimeout(timer); reject(error); });
    });
    const catalog = await this.request('tools/list', { threadStartKind: 'all' });
    this.catalog = new Map(catalog.tools.map(t => [t.name, t.namespace]));
    for (const name of ['read_thread', 'list_threads', 'send_message_to_thread'])
      if (!this.catalog.has(name)) throw new Error(`当前版本缺少接口：${name}`);
    for (const id of callerCandidates()) {
      try {
        const listing = await this.tool('list_threads', { limit: 1 }, id);
        if (Array.isArray(listing.threads)) { this.callerId = id; return; }
      } catch { /* The index may contain chats no longer accessible to this account. */ }
    }
    throw new Error('找不到可用的本地 Codex 聊天。请先在同一账户中打开或创建一个聊天。');
  }
  request(method, params) {
    if (!this.socket || this.socket.destroyed) return Promise.reject(new Error('Codex接口连接已关闭'));
    const id = ++this.seq;
    const payload = Buffer.from(JSON.stringify({ id, jsonrpc: '2.0', method, params }));
    const header = Buffer.alloc(4); header.writeUInt32LE(payload.length);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id); reject(new Error(`接口超时：${method}`));
      }, 45000);
      this.pending.set(id, { resolve, reject, timer });
      this.socket.write(Buffer.concat([header, payload]), error => {
        if (error) { clearTimeout(timer); this.pending.delete(id); reject(error); }
      });
    });
  }
  async tool(name, args, callerId = this.callerId) {
    const result = await this.request('tools/call', {
      tool: name, namespace: this.catalog.get(name), arguments: args,
      callerSource: 'codex', threadId: callerId, hostId: 'local',
      callId: `quota-watch-${crypto.randomUUID()}`, turnId: `quota-watch-${crypto.randomUUID()}`,
    });
    const text = (result.contentItems || []).filter(x => x.type === 'inputText').map(x => x.text).join('\n');
    if (!result.success) throw new Error(text || 'Codex工具调用失败');
    try { return JSON.parse(text); } catch { return { text }; }
  }
  close() { this.socket?.destroy(); }
}

function pipePaths() {
  const found = new Set();
  if (process.env.CODEX_APP_TOOLS_PIPE_PATH) found.add(process.env.CODEX_APP_TOOLS_PIPE_PATH);
  for (const name of fs.readdirSync('\\\\.\\pipe\\'))
    if (/^codex-app-tools-/.test(name)) found.add('\\\\.\\pipe\\' + name);
  return [...found];
}

function quotaFailure(snapshot) {
  const turn = snapshot.turns?.[0]; // read_thread returns newest first
  if (!turn || turn.status !== 'failed' || snapshot.thread?.status?.type === 'active') return null;
  const info = turn.error?.codexErrorInfo;
  if (info === 'usageLimitExceeded' || (info && typeof info === 'object' && 'usageLimitExceeded' in info)) return turn;
  // The desktop read_thread tool omits codexErrorInfo in actual failed turns.
  // Only inspect the server error, never assistant/user text or tool output.
  if (info == null && /^you(?:['’]ve| have) hit your usage limit\b/i.test(turn.error?.message || '')) return turn;
  return null;
}

function readLimits(threadId) {
  const root = path.join(codexDataDir, 'sessions');
  const files = fs.readdirSync(root, { recursive: true }).filter(name =>
    name.endsWith('.jsonl') && path.basename(name).includes(threadId)
  ).map(name => path.join(root, name));
  files.sort((a, b) => fs.statSync(b).mtimeMs - fs.statSync(a).mtimeMs);
  for (const file of files) {
    const fd = fs.openSync(file, 'r');
    let text;
    try {
      const size = fs.fstatSync(fd).size;
      const offset = Math.max(0, size - 2 * 1024 * 1024);
      const buffer = Buffer.alloc(size - offset);
      fs.readSync(fd, buffer, 0, buffer.length, offset);
      text = buffer.toString('utf8');
      if (offset) text = text.substring(text.indexOf('\n') + 1);
    } finally { fs.closeSync(fd); }
    for (const line of text.split('\n').reverse()) {
      let event;
      try { event = JSON.parse(line); } catch { continue; }
      if (event.type === 'event_msg' && event.payload?.type === 'token_count' && event.payload.rate_limits)
        return event.payload.rate_limits;
    }
  }
  return null;
}

function resetFromMessage(message, failedAt) {
  const match = /try again at\s+(.+?)\.?\s*$/i.exec(message || '');
  if (!match) return null;
  const value = match[1].replace(/(\d{1,2})(?:st|nd|rd|th)\b/gi, '$1');
  const clock = /^(\d{1,2}):(\d{2})\s*(AM|PM)$/i.exec(value);
  let reset;
  if (clock) {
    if (!failedAt || +clock[1] < 1 || +clock[1] > 12 || +clock[2] > 59) return null;
    // Codex formats the error in the computer's local time zone.
    const date = new Date(failedAt);
    const hour = +clock[1] % 12 + (clock[3].toUpperCase() === 'PM' ? 12 : 0);
    date.setHours(hour, +clock[2], 0, 0);
    if (date.getTime() <= failedAt) date.setDate(date.getDate() + 1);
    reset = date.getTime();
  } else {
    // A full date avoids shifting an old failure to today's clock time.
    if (!/\b\d{4}\b/.test(value)) return null;
    reset = Date.parse(value);
  }
  return Number.isFinite(reset) && (!failedAt || reset >= failedAt) ? reset : null;
}

function readyAt(limits, failedAt, now, message = '') {
  const resets = [];
  const fromError = resetFromMessage(message, failedAt);
  if (fromError !== null) resets.push(fromError);
  const exhausted = [limits?.primary, limits?.secondary].filter(w => w && w.used_percent >= 100);
  // Both the five-hour and weekly window must have reset if both are exhausted.
  if (exhausted.length && exhausted.every(w => Number.isFinite(w.resets_at))) {
    const reset = Math.max(...exhausted.map(w => w.resets_at * 1000));
    if (reset >= (failedAt || now)) resets.push(reset);
  }
  if (resets.length) return Math.max(...resets) + 60000;
  // No authoritative reset timestamp: one cautious retry after 30 minutes.
  return (failedAt || now) + 30 * 60 * 1000;
}

function save(state) {
  fs.writeFileSync(STORE + '.tmp', JSON.stringify(state, null, 2), 'utf8');
  fs.renameSync(STORE + '.tmp', STORE);
}

async function inspect(bridge, id) {
  return bridge.tool('read_thread', {
    threadId: id, hostId: 'local', turnLimit: 1, itemLimit: 1,
    maxOutputCharsPerItem: 0, includeOutputs: false,
  });
}

async function cycle(bridge, state, dryRun = false, deps = {}) {
  const now = deps.now ?? Date.now();
  const watchSince = deps.watchSince ?? now;
  const limitsFor = deps.limitsFor || readLimits;
  const persist = deps.persist || save;
  const report = deps.report || log;
  const listing = await bridge.tool('list_threads', { limit: 50 });
  const threads = [...(listing.pinnedThreads || []), ...(listing.threads || [])]
    .filter(t => t.kind === 'codex' && (!t.hostId || t.hostId === 'local'));
  const ids = new Set(threads.map(t => t.id));
  // Follow already-observed quota failures even if they leave the recent list.
  for (const [id, entry] of Object.entries(state)) if (entry.pending) ids.add(id);
  let count = 0;
  let waiting = 0, resumed = 0, skipped = 0, historical = 0;
  for (const id of ids) {
    let snapshot;
    try { snapshot = await inspect(bridge, id); }
    catch (error) { skipped++; report(`跳过暂不可读取的会话 ${id}：${error.message}`); continue; }
    const turn = quotaFailure(snapshot);
    if (!turn) {
      if (state[id]?.pending) { state[id].pending = false; if (!dryRun) persist(state); }
      continue;
    }
    const failedAt = (turn.completedAt || turn.startedAt || 0) * 1000;
    if (failedAt < Math.floor(watchSince / 1000) * 1000) { historical++; continue; }
    count++;
    const title = snapshot.thread.title || id;
    const previous = state[id];
    // A submitted or uncertain attempt is never resent for the same failed turn.
    if (previous?.turnId === turn.id && previous.submittedAt) continue;
    let limits = null;
    try { limits = limitsFor(id); } catch (error) { report(`未读取到额度记录：${error.message}`); }
    const firstSeen = previous?.turnId === turn.id ? previous.firstSeen : now;
    const due = readyAt(limits, failedAt || firstSeen, now, turn.error?.message);
    if (previous?.turnId !== turn.id || previous.due !== due)
      report(`发现额度暂停：${title}；最早重试时间 ${new Date(due).toLocaleString()}`);
    state[id] = { turnId: turn.id, firstSeen, due, pending: true };
    if (!dryRun) persist(state);
    if (now < due || dryRun) { waiting++; continue; }
    // Recheck immediately before sending so a user-resumed/completed task is skipped.
    const latest = quotaFailure(await inspect(bridge, id));
    if (latest?.id !== turn.id) continue;
    state[id].submittedAt = now;
    persist(state); // Write before sending; uncertain delivery must not duplicate work.
    try {
      const callerId = bridge.callerId === id ? threads.find(thread => thread.id !== id)?.id ?? bridge.callerId : bridge.callerId;
      await bridge.tool('send_message_to_thread', { threadId: id, hostId: 'local', prompt: PROMPT }, callerId);
      resumed++;
      report(`已请求续跑：${title}`);
    } catch (error) {
      report(`续跑请求结果不确定：${title}；${error.message}。为避免重复执行，不自动重发本次请求，请在Codex核对。`);
    }
  }
  return { inspected: ids.size, quotaFailures: count, waiting, resumed, skipped, historical };
}

async function stopWatcher() {
  const socket = net.createConnection(CONTROL_PIPE);
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => { socket.destroy(); reject(new Error('停止监测请求超时')); }, 5000);
      socket.once('connect', () => socket.write('stop\n'));
      socket.once('data', () => { clearTimeout(timer); resolve(); });
      socket.once('error', error => { clearTimeout(timer); reject(error); });
    });
    console.log('已请求停止自动续跑监测。');
  } finally { socket.destroy(); }
}

async function main() {
  if (process.argv.includes('--stop')) { await stopWatcher(); return; }
  const check = process.argv.includes('--check');
  const dryRun = check || process.argv.includes('--dry-run');
  let lock;
  let bridge;
  let stopping = false, wake = null;
  if (!dryRun) {
    // An exclusive listening named pipe prevents two watcher instances.
    lock = net.createServer(socket => {
      socket.setTimeout(5000, () => socket.destroy());
      socket.once('data', data => {
        if (data.toString('utf8').trim() !== 'stop') { socket.end(); return; }
        stopping = true;
        socket.end('stopping\n');
        bridge?.close();
        wake?.();
      });
    });
    await new Promise((resolve, reject) => {
      lock.once('error', () => reject(new Error('监测脚本已在运行，请勿重复启动')));
      lock.listen(CONTROL_PIPE, resolve);
    });
  }
  try {
    const saved = fs.existsSync(STORE) ? JSON.parse(fs.readFileSync(STORE, 'utf8')) : {};
    const watchSince = saved.watchSince ?? Date.now();
    const state = saved.threads ?? saved;
    const persist = threads => save({ watchSince, threads });
    if (!dryRun && saved.watchSince == null) persist(state);
    log(dryRun ? '只读检查模式，不发送续跑请求。' : '自动续跑监测已启动。每 60 秒检查一次，按 Ctrl+C 或运行 stop.cmd 停止。');
    log(`监测范围从 ${new Date(watchSince).toLocaleString()} 开始。`);
    do {
      const cycleStart = Date.now();
      try {
        if (!bridge) {
          let connectionError;
          for (const pipe of pipePaths()) {
            const candidate = new Bridge(pipe);
            try { await candidate.connect(); bridge = candidate; break; }
            catch (error) { connectionError = error; candidate.close(); }
          }
          if (!bridge) throw connectionError ?? new Error('未连接到 Codex 桌面端，请打开 Codex 并保持登录。');
          log('已连接Codex桌面端。');
        }
        const result = await cycle(bridge, state, dryRun, { watchSince, persist });
        log(`${check ? '只读检查通过' : '本轮检查完成'}：会话${result.inspected}个，额度暂停${result.quotaFailures}个，等待${result.waiting}个，已请求续跑${result.resumed}个，读取失败${result.skipped}个，跳过历史记录${result.historical}个。`);
        if (check && result.skipped) process.exitCode = 1;
      } catch (error) {
        bridge?.close(); bridge = null;
        if (!stopping) log(`等待恢复连接：${error.message}`);
        if (check) { process.exitCode = 1; break; }
      }
      if (!check && !stopping) await new Promise(resolve => {
        const timer = setTimeout(resolve, Math.max(1000, 60000 - (Date.now() - cycleStart)));
        wake = () => { clearTimeout(timer); resolve(); };
      });
      wake = null;
    } while (!check && !stopping);
  } finally { bridge?.close(); lock?.close(); }
  if (stopping) log('自动续跑监测已停止。');
}

module.exports = { Bridge, quotaFailure, readyAt, resetFromMessage, cycle, pipePaths, CONTROL_PIPE };
if (require.main === module) main().catch(error => { console.error(error.message); process.exitCode = 1; });
