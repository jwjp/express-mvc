const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');

require('dotenv').config();

process.env.NODE_ENV = 'development';
process.env.AUTH_ENABLED = 'true';
process.env.ALLOW_REGISTRATION = 'true';
process.env.SESSION_SECRET = 'redis-test-only-session-secret';
process.env.QUERY_LOG_ENABLED = 'false';
process.env.DB_ALLOW_PUBLIC_KEY_RETRIEVAL = 'true';
process.env.SESSION_STORE = 'redis';
process.env.CACHE_STORE = 'redis';
process.env.REDIS_URL = process.env.REDIS_URL || 'redis://127.0.0.1:6379';
delete process.env.CORS_ORIGINS;
delete process.env.RATE_LIMIT;
delete process.env.ALLOWED_IPS;
delete process.env.PASSWORD_RESET_DEBUG;
process.env.SMTP_HOST = '';
process.env.SMTP_FROM = '';
process.env.APP_BASE_URL = '';
process.env.SMTP_ALLOW_INSECURE = '';

if (process.env.RUN_REDIS_TESTS !== 'true') {
  console.error('Set RUN_REDIS_TESTS=true to run Redis session and cache tests.');
  process.exit(1);
}

if (process.env.DB_NAME !== 'sample') {
  console.error('Refusing to run Redis tests unless DB_NAME=sample.');
  process.exit(1);
}

const { db, executeRaw, closePool } = require('../modules/db');
const { readyRedis, closeRedis } = require('../modules/redisClient');

const request = async (baseUrl, requestPath, { method = 'GET', json, cookie } = {}) => {
  const headers = {};
  let payload;
  if (json) {
    headers['content-type'] = 'application/json';
    payload = JSON.stringify(json);
  }
  if (cookie) {
    headers.cookie = cookie;
  }

  const response = await fetch(`${baseUrl}${requestPath}`, {
    method,
    headers,
    body: payload
  });
  const text = await response.text();
  let body = null;

  try {
    body = JSON.parse(text);
  } catch (err) {
    body = text;
  }

  return { response, body };
};

const cookieHeader = (response) => {
  const cookies = typeof response.headers.getSetCookie === 'function'
    ? response.headers.getSetCookie()
    : [];
  return cookies.map((item) => item.split(';')[0]).filter(Boolean).join('; ');
};

const waitForDatabase = async () => {
  let lastError;
  for (let attempt = 1; attempt <= 15; attempt += 1) {
    try {
      await executeRaw('SELECT 1');
      return;
    } catch (err) {
      lastError = err;
      await new Promise((resolve) => setTimeout(resolve, 2000));
    }
  }
  throw lastError;
};

const applySchema = async () => {
  await waitForDatabase();
  const sql = fs.readFileSync(path.join(__dirname, '..', 'sql', 'schema.sql'), 'utf8');
  const statements = sql
    .split('\n')
    .filter((line) => !line.trim().startsWith('--'))
    .join('\n')
    .split(';')
    .map((statement) => statement.trim())
    .filter(Boolean);

  for (const statement of statements) {
    await executeRaw(statement);
  }
};

const collectKeys = async (match) => {
  const client = await readyRedis();
  const keys = [];
  for await (const key of client.scanIterator({ MATCH: match, COUNT: 100 })) {
    if (Array.isArray(key)) {
      keys.push(...key);
    } else {
      keys.push(key);
    }
  }
  return keys;
};

const withServer = async (app, callback) => {
  const server = app.listen(0);

  try {
    await new Promise((resolve, reject) => {
      server.once('listening', resolve);
      server.once('error', reject);
    });
    await callback(`http://127.0.0.1:${server.address().port}`);
  } finally {
    await new Promise((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()));
    });
  }
};

(async () => {
  const username = `ci${crypto.randomBytes(4).toString('hex')}`;
  const password = 'test-password-1';
  const fooIds = [];
  const barIds = [];
  let schemaReady = false;

  try {
    await applySchema();
    schemaReady = true;
    await readyRedis();
    const app = require('../app');

    await withServer(app, async (baseUrl) => {
      const created = await request(baseUrl, '/api/auth/register', {
        method: 'POST',
        json: { username, password }
      });
      assert.equal(created.response.status, 201);

      const loggedIn = await request(baseUrl, '/api/auth/login', {
        method: 'POST',
        json: { username, password }
      });
      assert.equal(loggedIn.response.status, 200);
      const cookie = cookieHeader(loggedIn.response);
      assert.ok(cookie.includes('sid='));

      const home = await request(baseUrl, '/', { cookie });
      assert.equal(home.response.status, 200);
      assert.match(home.body, new RegExp(username));

      const sessions = await collectKeys('sess:*');
      assert.ok(sessions.length >= 1);

      const listed = await request(baseUrl, '/users/sample?limit=10', { cookie });
      assert.equal(listed.response.status, 200);
      const totalBefore = Number(listed.body.data.pagination.total);
      const cached = await collectKeys('cache:foobar*');
      assert.ok(cached.length >= 1);

      const sample = await request(baseUrl, '/users/sample', {
        method: 'POST',
        cookie,
        json: { message: 'redis', comment: 'cache' }
      });
      assert.equal(sample.response.status, 200);
      fooIds.push(sample.body.data.fooId);
      barIds.push(sample.body.data.barId);

      const afterDelete = await collectKeys('cache:foobar*');
      assert.equal(afterDelete.length, 0);

      const afterWrite = await request(baseUrl, '/users/sample?limit=10', { cookie });
      assert.equal(afterWrite.response.status, 200);
      assert.ok(Number(afterWrite.body.data.pagination.total) >= totalBefore + 1);
      const restored = await collectKeys('cache:foobar*');
      assert.ok(restored.length >= 1);

      process.env.PASSWORD_RESET_DEBUG = 'true';
      const issued = await request(baseUrl, '/api/auth/forgot', {
        method: 'POST',
        json: { username }
      });
      delete process.env.PASSWORD_RESET_DEBUG;
      assert.match(issued.body.data.resetToken, /^[a-f0-9]{64}$/i);

      const reset = await request(baseUrl, '/api/auth/reset', {
        method: 'POST',
        cookie,
        json: { token: issued.body.data.resetToken, password: 'test-password-2' }
      });
      assert.equal(reset.response.status, 200);

      const stale = await request(baseUrl, '/users/sample', { cookie });
      assert.equal(stale.response.status, 401);
      assert.equal((await collectKeys('sess:*')).length, 0);

      const again = await request(baseUrl, '/api/auth/login', {
        method: 'POST',
        json: { username, password: 'test-password-2' }
      });
      assert.equal(again.response.status, 200);
    });
  } finally {
    if (schemaReady) {
      for (const id of barIds) {
        if (id) {
          await db('DELETE FROM bar WHERE id = ?', [id]);
        }
      }
      for (const id of fooIds) {
        if (id) {
          await db('DELETE FROM foo WHERE id = ?', [id]);
        }
      }
      await db('DELETE FROM users WHERE username = ?', [username]);
    }
    await closeRedis();
    await closePool();
  }

  console.log('Redis smoke tests passed.');
})().catch(async (err) => {
  console.error(err);
  try {
    await closeRedis();
  } catch (closeErr) {
    console.error(closeErr);
  }
  try {
    await closePool();
  } catch (closeErr) {
    console.error(closeErr);
  }
  process.exit(1);
});
