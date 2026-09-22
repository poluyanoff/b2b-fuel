#!/usr/bin/env node
/* Съёмка состояний прототипа через протокол DevTools. Без зависимостей.
 *
 *   node shot.js <файл.html> <папка> <ширина> <высота> <states.txt> [--mobile]
 *
 * states.txt: «состояние|режим|имя», режим page (страница целиком) или view
 * (по высоте экрана — модалки, шторки, прибитые панели).
 *
 * Почему протокол, а не флаг --screenshot: у флага нет эмуляции устройства,
 * поэтому мета-вьюпорт игнорируется и мобильная раскладка едет; плюс Chrome
 * не завершается после съёмки и высоту приходится угадывать по пикселям.
 */
'use strict';
const { spawn } = require('child_process');
const http = require('http');
const net = require('net');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const os = require('os');

const CHROME = process.env.CHROME ||
  '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';

/* ---------- минимальный клиент WebSocket ---------- */
class WS {
  constructor(url) {
    const u = new URL(url);
    this.seq = 0; this.waiting = new Map(); this.buf = Buffer.alloc(0); this.frag = [];
    this.ready = new Promise((res, rej) => {
      const key = crypto.randomBytes(16).toString('base64');
      this.sock = net.connect(u.port, u.hostname, () => {
        this.sock.write(
          `GET ${u.pathname}${u.search} HTTP/1.1\r\n` +
          `Host: ${u.host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n` +
          `Sec-WebSocket-Key: ${key}\r\nSec-WebSocket-Version: 13\r\n\r\n`);
      });
      this.sock.on('error', rej);
      const onHead = (chunk) => {
        this.buf = Buffer.concat([this.buf, chunk]);
        const i = this.buf.indexOf('\r\n\r\n');
        if (i < 0) return;
        const head = this.buf.slice(0, i).toString();
        if (!/101/.test(head)) return rej(new Error('рукопожатие не удалось: ' + head.split('\r\n')[0]));
        this.buf = this.buf.slice(i + 4);
        this.sock.removeListener('data', onHead);
        this.sock.on('data', (c) => { this.buf = Buffer.concat([this.buf, c]); this.drain(); });
        this.drain();
        res();
      };
      this.sock.on('data', onHead);
    });
  }
  drain() {
    for (;;) {
      if (this.buf.length < 2) return;
      const b0 = this.buf[0], b1 = this.buf[1];
      const fin = (b0 & 0x80) !== 0, op = b0 & 0x0f;
      let len = b1 & 0x7f, off = 2;
      if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (this.buf.length < 10) return; len = Number(this.buf.readBigUInt64BE(2)); off = 10; }
      if (this.buf.length < off + len) return;
      const payload = this.buf.slice(off, off + len);
      this.buf = this.buf.slice(off + len);
      if (op === 0x8) { this.sock.end(); return; }
      if (op === 0x9) { this.send(payload, 0xA); continue; }
      if (op === 0x1 || op === 0x0) {
        this.frag.push(payload);
        if (!fin) continue;
        const text = Buffer.concat(this.frag).toString('utf8');
        this.frag = [];
        let msg; try { msg = JSON.parse(text); } catch (e) { continue; }
        const w = this.waiting.get(msg.id);
        if (w) { this.waiting.delete(msg.id); msg.error ? w.rej(new Error(msg.error.message)) : w.res(msg.result); }
      }
    }
  }
  send(data, op = 0x1) {
    const mask = crypto.randomBytes(4);
    const len = data.length;
    let head;
    if (len < 126) head = Buffer.from([0x80 | op, 0x80 | len]);
    else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | op; head[1] = 0x80 | 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 0x80 | 127; head.writeBigUInt64BE(BigInt(len), 2); }
    const body = Buffer.from(data);
    for (let i = 0; i < body.length; i++) body[i] ^= mask[i & 3];
    this.sock.write(Buffer.concat([head, mask, body]));
  }
  call(method, params, sessionId) {
    const id = ++this.seq;
    const msg = { id, method, params: params || {} };
    if (sessionId) msg.sessionId = sessionId;
    return new Promise((res, rej) => {
      this.waiting.set(id, { res, rej });
      this.send(JSON.stringify(msg));
      setTimeout(() => { if (this.waiting.delete(id)) rej(new Error('нет ответа на ' + method)); }, 30000);
    });
  }
  close() { try { this.sock.end(); } catch (e) {} }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function getJSON(port, p) {
  return new Promise((res, rej) => {
    http.get({ host: '127.0.0.1', port, path: p }, (r) => {
      let d = ''; r.on('data', (c) => d += c); r.on('end', () => { try { res(JSON.parse(d)); } catch (e) { rej(e); } });
    }).on('error', rej);
  });
}

async function main() {
  const [file, out, wArg, hArg, list] = process.argv.slice(2);
  const mobile = process.argv.includes('--mobile');
  const W = parseInt(wArg, 10), VH = parseInt(hArg, 10);
  if (!file || !out || !W || !VH || !list) {
    console.error('usage: shot.js <файл.html> <папка> <ширина> <высота> <states.txt> [--mobile]');
    process.exit(1);
  }
  if (!fs.existsSync(CHROME)) { console.error('не найден Chrome: ' + CHROME); process.exit(1); }
  fs.mkdirSync(out, { recursive: true });

  const states = fs.readFileSync(list, 'utf8').split('\n')
    .map((l) => l.trim()).filter((l) => l && !l.startsWith('#'))
    .map((l) => { const p = l.split('|'); return { state: p[0], mode: (p[1] || 'page').trim(), name: (p[2] || p[0]).trim() }; });

  const port = 9500 + Math.floor(Math.random() * 400);
  const prof = fs.mkdtempSync(path.join(os.tmpdir(), 'protoshots-'));
  const chrome = spawn(CHROME, [
    '--headless=new', '--disable-gpu', '--no-sandbox', '--no-first-run',
    '--disable-background-networking', '--disable-sync', '--disable-default-apps',
    '--hide-scrollbars', '--force-color-profile=srgb',
    '--user-data-dir=' + prof, '--remote-debugging-port=' + port, 'about:blank'
  ], { stdio: 'ignore' });

  let ver = null;
  for (let i = 0; i < 100 && !ver; i++) {
    await sleep(150);
    try { ver = await getJSON(port, '/json/version'); } catch (e) {}
  }
  if (!ver) { chrome.kill('SIGKILL'); console.error('Chrome не поднял отладочный порт'); process.exit(1); }

  const ws = new WS(ver.webSocketDebuggerUrl);
  await ws.ready;
  const { targetId } = await ws.call('Target.createTarget', { url: 'about:blank' });
  const { sessionId } = await ws.call('Target.attachToTarget', { targetId, flatten: true });
  await ws.call('Page.enable', {}, sessionId);
  await ws.call('Runtime.enable', {}, sessionId);

  const base = 'file://' + path.resolve(file);
  let n = 0;
  for (const s of states) {
    n++;
    const num = String(n).padStart(2, '0');
    const dest = path.join(out, `${num}-${s.name}.png`);
    try {
      await ws.call('Emulation.setDeviceMetricsOverride',
        { width: W, height: VH, deviceScaleFactor: 2, mobile: mobile }, sessionId);
      await ws.call('Page.navigate', { url: base + '?state=' + encodeURIComponent(s.state) }, sessionId);
      await sleep(700);                       // загрузка, шрифты, инжект состояния

      let H = VH;
      if (s.mode === 'page') {
        // высоту берём из документа, спрятав всё, что прибито к экрану:
        // иначе нижняя панель тянет замер до самого низа окна
        const r = await ws.call('Runtime.evaluate', {
          returnByValue: true,
          expression: `(function(){
            var hid=[];
            document.querySelectorAll('body *').forEach(function(el){
              var cs=getComputedStyle(el);
              if(cs.position==='fixed'&&cs.display!=='none'){hid.push([el,el.style.display]);el.style.display='none';}
            });
            var h=Math.max(document.documentElement.scrollHeight, document.body.scrollHeight);
            hid.forEach(function(p){p[0].style.display=p[1];});
            return h;
          })()`
        }, sessionId);
        H = Math.max(VH, Math.ceil(r.result.value || VH));
        await ws.call('Emulation.setDeviceMetricsOverride',
          { width: W, height: H, deviceScaleFactor: 2, mobile: mobile }, sessionId);
        await sleep(250);
      }

      // страница шире экрана — мобильный Chrome отъедет зумом, и кадр «поедет» весь
      const ov = await ws.call('Runtime.evaluate', {
        returnByValue: true,
        expression: '[document.documentElement.scrollWidth, window.innerWidth]'
      }, sessionId);
      const [sw, iw] = ov.result.value || [0, 0];
      const wide = sw > iw + 4 ? `  ⚠ страница шире экрана: ${sw} при ${iw}` : '';

      const shot = await ws.call('Page.captureScreenshot',
        { format: 'png', captureBeyondViewport: false }, sessionId);
      fs.writeFileSync(dest, Buffer.from(shot.data, 'base64'));
      console.log(`${num}-${s.name}.png  ${W}×${H}${wide}`);
    } catch (e) {
      console.log(`!! ${s.state}: ${e.message}`);
    }
  }

  ws.close();
  chrome.kill('SIGKILL');
  await sleep(200);
  try { fs.rmSync(prof, { recursive: true, force: true }); } catch (e) {}
  console.log('ГОТОВО-' + W);
}

main().catch((e) => { console.error(e); process.exit(1); });
