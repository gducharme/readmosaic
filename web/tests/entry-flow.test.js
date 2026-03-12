const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');
const http = require('node:http');
const { Duplex } = require('node:stream');

class MockSocket extends Duplex {
  constructor() {
    super();
    this.chunks = [];
    this.remoteAddress = '127.0.0.1';
  }

  _read() {}

  _write(chunk, _encoding, callback) {
    this.chunks.push(Buffer.from(chunk));
    callback();
  }

  _final(callback) {
    callback();
  }

  setTimeout() {}

  setNoDelay() {}

  setKeepAlive() {}

  destroy(error) {
    if (error) {
      this.emit('error', error);
    }
    this.emit('close');
  }
}

async function writeFixture(root, lang, files) {
  const dir = path.join(root, lang);
  await fs.mkdir(dir, { recursive: true });
  await Promise.all(Object.entries(files).map(([filename, content]) =>
    fs.writeFile(path.join(dir, filename), content, 'utf8')));
}

async function createFixtureData() {
  const dataDir = await fs.mkdtemp(path.join(os.tmpdir(), 'mosaic-web-test-'));
  await writeFixture(dataDir, 'English', {
    '001-preface.md': '# Preface\n\nEnglish diagnostic.',
    '002-Chapter1.md': '# Chapter 1\n\nEnglish divergence.',
  });
  await writeFixture(dataDir, 'French', {
    '001-preface.md': '# Preface\n\nDiagnostic francais.',
    '002-Chapter1.md': '# Chapitre 1\n\nPoint de divergence.',
  });
  await writeFixture(dataDir, 'Broken', {
    '002-Chapter1.md': '# Chapter 1\n\nShould stay hidden.',
  });
  return dataDir;
}

function loadAppForDataDir(dataDir) {
  process.env.DATA_DIR = dataDir;
  process.env.SIGNAL_CODE = 'SIGNAL';
  const serverPath = path.join(__dirname, '..', 'server.js');
  delete require.cache[serverPath];
  return require(serverPath).app;
}

function parseSocketBody(rawResponse) {
  const separator = '\r\n\r\n';
  const separatorIndex = rawResponse.indexOf(separator);
  if (separatorIndex === -1) return '';
  return rawResponse.slice(separatorIndex + separator.length);
}

async function request(app, { method = 'GET', url = '/', headers = {}, body = '' }) {
  return new Promise((resolve, reject) => {
    const socket = new MockSocket();
    const req = new http.IncomingMessage(socket);
    const normalizedHeaders = { ...headers };
    if (body && normalizedHeaders['content-length'] == null) {
      normalizedHeaders['content-length'] = String(Buffer.byteLength(body));
    }
    req.method = method;
    req.url = url;
    req.headers = normalizedHeaders;
    req.connection = socket;
    req.socket = socket;

    const res = new http.ServerResponse(req);
    res.assignSocket(socket);
    res.on('finish', () => {
      const raw = Buffer.concat(socket.chunks).toString('utf8');
      resolve({
        statusCode: res.statusCode,
        headers: res.getHeaders(),
        body: parseSocketBody(raw),
      });
    });
    res.on('error', reject);

    app.handle(req, res, reject);
    if (body) req.push(body);
    req.push(null);
  });
}

test('public entry flow exposes preface and gates chapter 1 behind SIGNAL', async (t) => {
  const dataDir = await createFixtureData();
  const app = loadAppForDataDir(dataDir);

  t.after(async () => {
    delete process.env.DATA_DIR;
    delete process.env.SIGNAL_CODE;
    await fs.rm(dataDir, { recursive: true, force: true });
  });

  const landing = await request(app, { url: '/' });
  assert.equal(landing.statusCode, 200);
  assert.match(landing.body, /<main id="app" class="terminal"><\/main>/);

  const prefaceRoute = await request(app, { url: '/preface?lang=French' });
  assert.equal(prefaceRoute.statusCode, 200);
  assert.match(prefaceRoute.body, /<script src="\/app\.js"><\/script>/);

  const langsResponse = await request(app, { url: '/api/langs' });
  assert.equal(langsResponse.statusCode, 200);
  assert.deepEqual(JSON.parse(langsResponse.body), ['English', 'French']);

  const heroScrollsResponse = await request(app, { url: '/hero_scrolls.json' });
  assert.equal(heroScrollsResponse.statusCode, 200);
  const heroScrolls = JSON.parse(heroScrollsResponse.body);
  assert.equal(heroScrolls.length, 4);
  assert.equal(heroScrolls[0].translations.English.title, 'SCROLL 01: THE CENTRIFUGE');

  const prefaceResponse = await request(app, { url: '/api/content/English/001-preface.md' });
  assert.equal(prefaceResponse.statusCode, 200);
  assert.match(prefaceResponse.body, /English diagnostic/);

  const gatedResponse = await request(app, { url: '/api/content/English/002-Chapter1.md' });
  assert.equal(gatedResponse.statusCode, 401);
  assert.deepEqual(JSON.parse(gatedResponse.body), {
    error: 'Unauthorized.',
    code: 'signal_required',
  });

  const invalidUnlock = await request(app, {
    method: 'POST',
    url: '/api/unlock/chapter1',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ code: 'WRONG' }),
  });
  assert.equal(invalidUnlock.statusCode, 401);
  assert.deepEqual(JSON.parse(invalidUnlock.body), {
    error: 'Unauthorized.',
    code: 'signal_invalid',
  });

  const validUnlock = await request(app, {
    method: 'POST',
    url: '/api/unlock/chapter1',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ code: 'SIGNAL' }),
  });
  assert.equal(validUnlock.statusCode, 200);
  assert.deepEqual(JSON.parse(validUnlock.body), { ok: true });

  const chapterResponse = await request(app, {
    url: '/api/content/English/002-Chapter1.md',
    headers: { 'x-signal-code': 'SIGNAL' },
  });
  assert.equal(chapterResponse.statusCode, 200);
  assert.match(chapterResponse.body, /English divergence/);
});
