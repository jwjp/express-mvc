const assert = require('node:assert/strict');
const net = require('node:net');
const { authentication } = require('../middleware/authentication');

const request = async (baseUrl, path, options = {}) => {
  const response = await fetch(`${baseUrl}${path}`, options);
  const text = await response.text();
  let body = null;

  try {
    body = JSON.parse(text);
  } catch (err) {
    body = text;
  }

  return { response, body };
};

const withServer = async (app, callback) => {
  const server = app.listen(0);

  try {
    await new Promise((resolve, reject) => {
      server.once('listening', resolve);
      server.once('error', reject);
    });

    const baseUrl = `http://127.0.0.1:${server.address().port}`;
    await callback(baseUrl);
  } finally {
    await new Promise((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()));
    });
  }
};

const clearAppCache = () => {
  delete require.cache[require.resolve('../app')];
};

const resetRuntimeEnv = () => {
  process.env.NODE_ENV = 'development';
  delete process.env.CORS_ORIGINS;
  delete process.env.SESSION_SECRET;
  delete process.env.AUTH_ENABLED;
  delete process.env.ALLOW_REGISTRATION;
  delete process.env.RATE_LIMIT;
  delete process.env.ALLOWED_IPS;
  delete process.env.SESSION_STORE;
  delete process.env.CACHE_STORE;
  delete process.env.CACHE_TTL_SECONDS;
  delete process.env.REDIS_URL;
  delete process.env.PASSWORD_RESET_DEBUG;
  process.env.SMTP_HOST = '';
  process.env.SMTP_PORT = '';
  process.env.SMTP_FROM = '';
  process.env.SMTP_USER = '';
  process.env.SMTP_PASSWORD = '';
  process.env.SMTP_SECURE = '';
  process.env.SMTP_ALLOW_INSECURE = '';
  process.env.APP_BASE_URL = '';
};

const runAuth = (path, { session = {}, ip = '127.0.0.1' } = {}) => new Promise((resolve) => {
  const req = {
    path,
    session,
    ip,
    socket: { remoteAddress: ip }
  };
  const res = {
    statusCode: 200,
    status(code) {
      this.statusCode = code;
      return this;
    },
    json(body) {
      resolve({ status: this.statusCode, body });
    },
    redirect(location) {
      resolve({ status: 302, location });
    }
  };

  authentication(req, res, () => resolve({ status: 200, next: true }));
});

(async () => {
  const { hashPassword, verifyPassword } = require('../modules/password');
  const hashed = await hashPassword('test-password-1');
  assert.equal(await verifyPassword('test-password-1', hashed), true);
  assert.equal(await verifyPassword('wrong-password', hashed), false);

  const { notifyReady } = require('../modules/processReady');
  let readyMessage = '';
  notifyReady((message) => {
    readyMessage = message;
  });
  assert.equal(readyMessage, 'ready');
  notifyReady(undefined);
  assert.equal(readyMessage, 'ready');

  const { resetLink, sendPasswordReset } = require('../modules/mailer');
  process.env.NODE_ENV = 'development';
  process.env.SMTP_HOST = '';
  process.env.SMTP_FROM = '';
  process.env.APP_BASE_URL = 'http://127.0.0.1:3000';
  const resetToken = 'a'.repeat(64);
  assert.equal(resetLink(resetToken), `http://127.0.0.1:3000/reset?token=${resetToken}`);
  assert.equal(await sendPasswordReset({ email: 'person@example.com', token: resetToken }), false);
  assert.equal(await sendPasswordReset({ email: 'bad\r\n@example.com', token: resetToken }), false);

  const captured = [];
  const smtp = net.createServer((socket) => {
    let buffer = '';
    let dataMode = false;
    let data = '';
    const finishData = () => {
      captured.push(data);
      dataMode = false;
      data = '';
      socket.write('250 OK\r\n');
    };
    socket.write('220 localhost ESMTP\r\n');
    socket.on('data', (chunk) => {
      buffer += chunk.toString('utf8');
      if (dataMode) {
        data += buffer;
        buffer = '';
        if (data.includes('\r\n.\r\n')) {
          finishData();
        }
        return;
      }
      while (buffer.includes('\r\n')) {
        const end = buffer.indexOf('\r\n');
        const line = buffer.slice(0, end);
        buffer = buffer.slice(end + 2);
        const upper = line.toUpperCase();
        if (upper === 'DATA') {
          dataMode = true;
          data = buffer;
          buffer = '';
          socket.write('354 Go\r\n');
          if (data.includes('\r\n.\r\n')) {
            finishData();
          }
          return;
        }
        if (upper === 'QUIT') {
          socket.write('221 bye\r\n');
          return;
        }
        socket.write('250 OK\r\n');
      }
    });
  });
  await new Promise((resolve) => smtp.listen(0, '127.0.0.1', resolve));
  process.env.SMTP_HOST = '127.0.0.1';
  process.env.SMTP_PORT = String(smtp.address().port);
  process.env.SMTP_FROM = 'reset@example.com';
  process.env.SMTP_ALLOW_INSECURE = 'true';
  process.env.SMTP_SECURE = '';
  process.env.SMTP_USER = '';
  try {
    const mailedToken = 'b'.repeat(64);
    assert.equal(await sendPasswordReset({
      email: 'person@example.com',
      token: mailedToken
    }), true);
    assert.match(captured.join('\n'), new RegExp(mailedToken));
    assert.match(captured.join('\n'), /person@example.com/);
  } finally {
    await new Promise((resolve) => smtp.close(resolve));
    resetRuntimeEnv();
  }

  const cache = require('../modules/cache');
  delete process.env.CACHE_STORE;
  delete process.env.CACHE_TTL_SECONDS;
  assert.equal(cache.ttlSeconds(), 30);
  process.env.CACHE_TTL_SECONDS = '0';
  assert.equal(cache.ttlSeconds(), 30);
  delete process.env.CACHE_TTL_SECONDS;
  await cache.set('smoke:item', { ok: true }, 60);
  assert.deepEqual(await cache.get('smoke:item'), { ok: true });
  await cache.set('smoke:count', 0, 60);
  assert.equal(await cache.get('smoke:count'), 0);
  await cache.delPrefix('smoke:');
  assert.equal(await cache.get('smoke:item'), null);
  await cache.closeCache();
  process.env.CACHE_STORE = 'nope';
  await assert.rejects(() => cache.get('smoke:item'), /Unknown CACHE_STORE/);
  delete process.env.CACHE_STORE;

  const login = await runAuth('/login');
  assert.equal(login.next, true);

  const loginExtra = await runAuth('/login-extra');
  assert.equal(loginExtra.status, 302);
  assert.equal(loginExtra.location, '/login?error=empty_user');

  const loggedInLogin = await runAuth('/login', { session: { user_id: 7 } });
  assert.equal(loggedInLogin.status, 302);
  assert.equal(loggedInLogin.location, '/');

  const page = await runAuth('/settings');
  assert.equal(page.status, 302);
  assert.equal(page.location, '/login?error=empty_user');

  const authed = await runAuth('/users/sample', { session: { user_id: 7 } });
  assert.equal(authed.next, true);

  process.env.ALLOWED_IPS = '*';
  const wildcard = await runAuth('/users/sample');
  assert.equal(wildcard.status, 401);

  process.env.ALLOWED_IPS = '127.0.0.1';
  const allowedIp = await runAuth('/users/sample');
  assert.equal(allowedIp.next, true);

  process.env.ALLOWED_IPS = '10.0.0.8';
  const otherIp = await runAuth('/users/sample');
  assert.equal(otherIp.status, 401);
  delete process.env.ALLOWED_IPS;

  clearAppCache();
  resetRuntimeEnv();

  const app = require('../app');
  await withServer(app, async (baseUrl) => {
    const home = await request(baseUrl, '/');
    assert.equal(home.response.status, 200);
    assert.match(home.response.headers.get('cache-control') || '', /no-store/);
    assert.match(home.body, /Welcome to Express/);
    assert.match(home.body, /href="\/login"/);
    assert.doesNotMatch(home.body, /Sign out/);

    const staleHome = await request(baseUrl, '/index');
    assert.equal(staleHome.response.status, 404);

    const resetNotice = await request(baseUrl, '/login?notice=reset');
    assert.equal(resetNotice.response.status, 200);
    assert.match(resetNotice.body, /Password updated\. Sign in\./);

    const forgotPage = await request(baseUrl, '/forgot');
    assert.equal(forgotPage.response.status, 200);
    assert.match(forgotPage.body, /Reset password/);

    const badForgot = await request(baseUrl, '/api/auth/forgot', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: '{}'
    });
    assert.equal(badForgot.response.status, 400);
    assert.equal(badForgot.body.success, false);

    const badReset = await request(baseUrl, '/reset');
    assert.equal(badReset.response.status, 400);
    assert.match(badReset.body, /This reset link is invalid/);

    const admin = await request(baseUrl, '/admin', { redirect: 'manual' });
    assert.equal(admin.response.status, 302);
    assert.equal(admin.response.headers.get('location'), '/login?error=empty_user');

    const browserLogout = await request(baseUrl, '/logout', {
      method: 'POST',
      redirect: 'manual'
    });
    assert.equal(browserLogout.response.status, 302);
    assert.equal(browserLogout.response.headers.get('location'), '/');

    const loginPage = await request(baseUrl, '/login');
    assert.equal(loginPage.response.status, 200);
    assert.match(loginPage.body, /Sign in/);

    const badLogin = await request(baseUrl, '/login', {
      method: 'POST',
      headers: { 'content-type': 'application/x-www-form-urlencoded' },
      body: 'username=ab&password=short'
    });
    assert.equal(badLogin.response.status, 400);
    assert.match(badLogin.body, /Check the username and password/);

    const registerPage = await request(baseUrl, '/register');
    assert.equal(registerPage.response.status, 404);
    assert.match(registerPage.body, /Not found/);

    const badApiLogin = await request(baseUrl, '/api/auth/login', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: '{}'
    });
    assert.equal(badApiLogin.response.status, 400);
    assert.equal(badApiLogin.body.success, false);

    const closedRegister = await request(baseUrl, '/api/auth/register', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ username: 'someone', password: 'test-password-1' })
    });
    assert.equal(closedRegister.response.status, 404);

    const logout = await request(baseUrl, '/api/auth/logout', { method: 'POST' });
    assert.equal(logout.response.status, 200);
    assert.equal(logout.body.success, true);

    const css = await request(baseUrl, '/stylesheets/style.css');
    assert.equal(css.response.status, 200);
    assert.match(css.body, /Lucida Grande/);

    const health = await request(baseUrl, '/health');
    assert.equal(health.response.status, 200);
    assert.equal(health.body.success, true);
    assert.equal(health.body.data.status, 'ok');

    const api = await request(baseUrl, '/api');
    assert.equal(api.response.status, 200);
    assert.equal(api.response.headers.has('x-powered-by'), false);
    assert.equal(api.body.success, true);
    assert.equal(api.body.message, 'Success');
    assert.equal(api.body.data.message, 'API is working');

    const missing = await request(baseUrl, '/missing-route');
    assert.equal(missing.response.status, 404);
    assert.equal(missing.body.success, false);

    const invalidLimit = await request(baseUrl, '/users/sample?limit=101');
    assert.equal(invalidLimit.response.status, 400);
    assert.equal(invalidLimit.body.success, false);

    const invalidId = await request(baseUrl, '/users/sample/abc');
    assert.equal(invalidId.response.status, 400);
    assert.equal(invalidId.body.success, false);
  });

  clearAppCache();
  resetRuntimeEnv();
  process.env.NODE_ENV = 'production';
  delete process.env.SESSION_SECRET;
  assert.throws(() => require('../app'), /SESSION_SECRET/);

  clearAppCache();
  resetRuntimeEnv();
  process.env.NODE_ENV = 'production';
  process.env.SESSION_SECRET = 'test-only-strong-session-secret';
  process.env.CORS_ORIGINS = 'http://allowed.local';

  const productionApp = require('../app');
  await withServer(productionApp, async (baseUrl) => {
    const blockedCors = await request(baseUrl, '/api', {
      headers: { Origin: 'http://blocked.local' }
    });

    assert.equal(blockedCors.response.status, 403);
    assert.equal(blockedCors.body.success, false);
  });

  clearAppCache();
  resetRuntimeEnv();
  process.env.AUTH_ENABLED = 'true';

  const authApp = require('../app');
  await withServer(authApp, async (baseUrl) => {
    const home = await request(baseUrl, '/');
    assert.equal(home.response.status, 200);

    const health = await request(baseUrl, '/health');
    assert.equal(health.response.status, 200);

    const css = await request(baseUrl, '/stylesheets/style.css');
    assert.equal(css.response.status, 200);

    const api = await request(baseUrl, '/api');
    assert.equal(api.response.status, 401);
    assert.equal(api.body.success, false);

    const users = await request(baseUrl, '/users');
    assert.equal(users.response.status, 401);
    assert.equal(users.body.success, false);

    const loginPage = await request(baseUrl, '/login');
    assert.equal(loginPage.response.status, 200);
    assert.match(loginPage.body, /Sign in to continue|Sign in/);

    const registerPage = await request(baseUrl, '/register');
    assert.equal(registerPage.response.status, 404);

    const forgotPage = await request(baseUrl, '/forgot');
    assert.equal(forgotPage.response.status, 200);

    const badForgot = await request(baseUrl, '/api/auth/forgot', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: '{}'
    });
    assert.equal(badForgot.response.status, 400);

    const admin = await request(baseUrl, '/admin', { redirect: 'manual' });
    assert.equal(admin.response.status, 302);
    assert.equal(admin.response.headers.get('location'), '/login?error=empty_user');

    const browserLogout = await request(baseUrl, '/logout', {
      method: 'POST',
      redirect: 'manual'
    });
    assert.equal(browserLogout.response.status, 302);
    assert.equal(browserLogout.response.headers.get('location'), '/');
  });

  clearAppCache();
  resetRuntimeEnv();
  process.env.RATE_LIMIT = '2';

  const limitedApp = require('../app');
  await withServer(limitedApp, async (baseUrl) => {
    for (let i = 0; i < 5; i += 1) {
      const health = await request(baseUrl, '/health');
      assert.equal(health.response.status, 200);
    }

    const first = await request(baseUrl, '/api');
    const second = await request(baseUrl, '/api');
    const third = await request(baseUrl, '/api');
    assert.equal(first.response.status, 200);
    assert.equal(second.response.status, 200);
    assert.equal(third.response.status, 429);
  });

  const savedDbEnv = {
    DB_HOST: process.env.DB_HOST,
    DB_NAME: process.env.DB_NAME,
    DB_USERNAME: process.env.DB_USERNAME
  };
  delete process.env.DB_HOST;
  delete process.env.DB_NAME;
  delete process.env.DB_USERNAME;

  const { db, closePool } = require('../modules/db');
  await assert.rejects(() => db('SELECT 1'), /Missing database configuration/);
  await closePool();

  for (const [key, value] of Object.entries(savedDbEnv)) {
    if (value === undefined) {
      delete process.env[key];
    } else {
      process.env[key] = value;
    }
  }

  console.log('Smoke tests passed.');
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
