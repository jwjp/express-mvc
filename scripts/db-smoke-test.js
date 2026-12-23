const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');

require('dotenv').config();

process.env.NODE_ENV = 'development';
process.env.AUTH_ENABLED = 'true';
process.env.ALLOW_REGISTRATION = 'true';
process.env.SESSION_SECRET = 'db-test-only-session-secret';
process.env.QUERY_LOG_ENABLED = 'false';
process.env.DB_ALLOW_PUBLIC_KEY_RETRIEVAL = 'true';
delete process.env.CORS_ORIGINS;
delete process.env.RATE_LIMIT;
delete process.env.ALLOWED_IPS;
delete process.env.SESSION_STORE;
delete process.env.CACHE_STORE;
delete process.env.REDIS_URL;
delete process.env.PASSWORD_RESET_DEBUG;
process.env.SMTP_HOST = '';
process.env.SMTP_FROM = '';
process.env.APP_BASE_URL = '';
process.env.SMTP_ALLOW_INSECURE = '';

if (process.env.RUN_DB_TESTS !== 'true') {
  console.error('Set RUN_DB_TESTS=true to run database tests against DB_NAME=sample.');
  process.exit(1);
}

if (process.env.DB_NAME !== 'sample') {
  console.error('Refusing to run database tests unless DB_NAME=sample.');
  process.exit(1);
}

const { db, executeRaw, closePool } = require('../modules/db');

const request = async (baseUrl, requestPath, { method = 'GET', json, form, cookie, redirect } = {}) => {
  const headers = {};
  let payload;
  if (json) {
    headers['content-type'] = 'application/json';
    payload = JSON.stringify(json);
  }
  if (form) {
    headers['content-type'] = 'application/x-www-form-urlencoded';
    payload = new URLSearchParams(form).toString();
  }
  if (cookie) {
    headers.cookie = cookie;
  }

  const response = await fetch(`${baseUrl}${requestPath}`, {
    method,
    headers,
    body: payload,
    redirect: redirect || 'follow'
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
  const otherName = `em${crypto.randomBytes(4).toString('hex')}`;
  const password = 'test-password-1';
  let userId = null;
  const fooIds = [];
  const barIds = [];
  let schemaReady = false;

  try {
    await applySchema();
    schemaReady = true;
    const app = require('../app');

    await withServer(app, async (baseUrl) => {
      const created = await request(baseUrl, '/api/auth/register', {
        method: 'POST',
        json: { username, password }
      });
      assert.equal(created.response.status, 201);
      assert.equal(created.body.success, true);
      assert.equal(created.body.data.username, username);
      userId = created.body.data.id;

      const duplicate = await request(baseUrl, '/api/auth/register', {
        method: 'POST',
        json: { username, password }
      });
      assert.equal(duplicate.response.status, 409);

      const wrong = await request(baseUrl, '/api/auth/login', {
        method: 'POST',
        json: { username, password: 'wrong-password' }
      });
      assert.equal(wrong.response.status, 401);

      const denied = await request(baseUrl, '/users/sample');
      assert.equal(denied.response.status, 401);

      const formLogin = await request(baseUrl, '/login', {
        method: 'POST',
        redirect: 'manual',
        form: { username, password }
      });
      assert.equal(formLogin.response.status, 302);
      assert.equal(formLogin.response.headers.get('location'), '/');
      assert.ok(cookieHeader(formLogin.response).includes('sid='));

      const loggedIn = await request(baseUrl, '/api/auth/login', {
        method: 'POST',
        json: { username, password }
      });
      assert.equal(loggedIn.response.status, 200);
      assert.equal(loggedIn.body.data.userId, userId);
      const cookie = cookieHeader(loggedIn.response);
      assert.ok(cookie.includes('sid='));

      const home = await request(baseUrl, '/', { cookie });
      assert.equal(home.response.status, 200);
      assert.match(home.body, new RegExp(username));
      assert.match(home.body, /Sign out/);

      const memberAdmin = await request(baseUrl, '/admin', { cookie });
      assert.equal(memberAdmin.response.status, 403);
      assert.match(memberAdmin.body, /Forbidden/);

      await db('UPDATE users SET role = ? WHERE username = ?', ['admin', username]);
      const adminLogin = await request(baseUrl, '/api/auth/login', {
        method: 'POST',
        json: { username, password }
      });
      assert.equal(adminLogin.response.status, 200);
      const adminCookie = cookieHeader(adminLogin.response);
      const adminPage = await request(baseUrl, '/admin', { cookie: adminCookie });
      assert.equal(adminPage.response.status, 200);
      assert.match(adminPage.body, /Admin/);
      assert.match(adminPage.body, new RegExp(username));

      const otherEmail = `${otherName}@example.com`;
      const other = await request(baseUrl, '/api/auth/register', {
        method: 'POST',
        json: { username: otherName, password, email: otherEmail }
      });
      assert.equal(other.response.status, 201);
      assert.equal(other.body.data.email, otherEmail);

      const duplicateEmail = await request(baseUrl, '/api/auth/register', {
        method: 'POST',
        json: { username: `${otherName}x`, password, email: otherEmail }
      });
      assert.equal(duplicateEmail.response.status, 409);
      assert.match(duplicateEmail.body.message, /email/i);

      const otherLogin = await request(baseUrl, '/api/auth/login', {
        method: 'POST',
        json: { username: otherName, password }
      });
      assert.equal(otherLogin.response.status, 200);
      const otherCookie = cookieHeader(otherLogin.response);
      const otherSample = await request(baseUrl, '/users/sample?limit=10', { cookie: otherCookie });
      assert.equal(otherSample.response.status, 200);

      const promoted = await request(baseUrl, '/admin/role', {
        method: 'POST',
        cookie: adminCookie,
        redirect: 'manual',
        form: { username: otherName, role: 'admin' }
      });
      assert.equal(promoted.response.status, 302);
      assert.equal(promoted.response.headers.get('location'), '/admin?notice=updated');

      const promotedSession = await request(baseUrl, '/users/sample?limit=10', { cookie: otherCookie });
      assert.equal(promotedSession.response.status, 401);

      const otherAdminLogin = await request(baseUrl, '/api/auth/login', {
        method: 'POST',
        json: { username: otherName, password }
      });
      const otherAdminCookie = cookieHeader(otherAdminLogin.response);
      const otherAdmin = await request(baseUrl, '/admin', { cookie: otherAdminCookie });
      assert.equal(otherAdmin.response.status, 200);
      assert.ok(otherAdmin.body.includes(otherEmail));

      const ownRole = await request(baseUrl, '/admin/role', {
        method: 'POST',
        cookie: otherAdminCookie,
        form: { username: otherName, role: 'member' }
      });
      assert.equal(ownRole.response.status, 400);
      assert.match(ownRole.body, /cannot change your own role/i);

      const sample = await request(baseUrl, '/users/sample', {
        method: 'POST',
        cookie,
        json: { message: 'hello', comment: 'world' }
      });
      assert.equal(sample.response.status, 200);
      assert.equal(sample.body.success, true);
      fooIds.push(sample.body.data.fooId);
      barIds.push(sample.body.data.barId);

      const list = await request(baseUrl, '/users/sample?limit=10', { cookie });
      assert.equal(list.response.status, 200);
      const totalBefore = Number(list.body.data.pagination.total);
      assert.ok(totalBefore >= 1);
      assert.ok(list.body.data.users.some((row) => Number(row.id) === Number(barIds[0]) && row.comment === 'world'));

      const second = await request(baseUrl, '/users/sample', {
        method: 'POST',
        cookie,
        json: { message: 'cached', comment: 'row' }
      });
      assert.equal(second.response.status, 200);
      fooIds.push(second.body.data.fooId);
      barIds.push(second.body.data.barId);

      const afterWrite = await request(baseUrl, '/users/sample?limit=10', { cookie });
      assert.equal(afterWrite.response.status, 200);
      assert.ok(Number(afterWrite.body.data.pagination.total) >= totalBefore + 1);

      const one = await request(baseUrl, `/users/sample/${barIds[0]}`, { cookie });
      assert.equal(one.response.status, 200);
      assert.equal(one.body.data.message, 'hello');
      assert.equal(one.body.data.comment, 'world');

      delete process.env.PASSWORD_RESET_DEBUG;
      const quietReset = await request(baseUrl, '/api/auth/forgot', {
        method: 'POST',
        json: { username }
      });
      assert.equal(quietReset.response.status, 200);
      assert.equal(quietReset.body.success, true);
      assert.equal(quietReset.body.data, undefined);
      assert.match(quietReset.body.message, /If the account exists/);

      const htmlForgot = await request(baseUrl, '/forgot', {
        method: 'POST',
        form: { username }
      });
      assert.equal(htmlForgot.response.status, 200);
      assert.match(htmlForgot.body, /If the account exists/);
      assert.doesNotMatch(htmlForgot.body, /[a-f0-9]{64}/i);

      process.env.PASSWORD_RESET_DEBUG = 'true';
      const issued = await request(baseUrl, '/api/auth/forgot', {
        method: 'POST',
        json: { username }
      });
      delete process.env.PASSWORD_RESET_DEBUG;
      assert.equal(issued.response.status, 200);
      assert.match(issued.body.data.resetToken, /^[a-f0-9]{64}$/i);

      const nextPassword = 'test-password-2';
      const reset = await request(baseUrl, '/api/auth/reset', {
        method: 'POST',
        cookie,
        json: { token: issued.body.data.resetToken, password: nextPassword }
      });
      assert.equal(reset.response.status, 200);
      assert.equal(reset.body.success, true);

      const staleSession = await request(baseUrl, '/users/sample', { cookie });
      assert.equal(staleSession.response.status, 401);
      const staleAdmin = await request(baseUrl, '/admin', {
        cookie: adminCookie,
        redirect: 'manual'
      });
      assert.equal(staleAdmin.response.status, 302);

      const oldPassword = await request(baseUrl, '/api/auth/login', {
        method: 'POST',
        json: { username, password }
      });
      assert.equal(oldPassword.response.status, 401);

      const renewed = await request(baseUrl, '/api/auth/login', {
        method: 'POST',
        json: { username, password: nextPassword }
      });
      assert.equal(renewed.response.status, 200);
      const renewedCookie = cookieHeader(renewed.response);

      const browserLogout = await request(baseUrl, '/logout', {
        method: 'POST',
        cookie: renewedCookie,
        redirect: 'manual'
      });
      assert.equal(browserLogout.response.status, 302);
      assert.equal(browserLogout.response.headers.get('location'), '/');

      const afterBrowserLogout = await request(baseUrl, '/users/sample', { cookie: renewedCookie });
      assert.equal(afterBrowserLogout.response.status, 401);

      const loggedOut = await request(baseUrl, '/api/auth/logout', {
        method: 'POST',
        cookie
      });
      assert.equal(loggedOut.response.status, 200);

      const afterLogout = await request(baseUrl, '/users/sample', { cookie });
      assert.equal(afterLogout.response.status, 401);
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
      await db('DELETE FROM users WHERE username = ?', [otherName]);
      await db('DELETE FROM users WHERE username = ?', [`${otherName}x`]);
    }
    await closePool();
  }

  console.log('Database smoke tests passed.');
})().catch(async (err) => {
  console.error(err);
  try {
    await closePool();
  } catch (closeErr) {
    console.error(closeErr);
  }
  process.exit(1);
});
