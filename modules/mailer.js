const net = require('node:net');
const tls = require('node:tls');
const { once } = require('node:events');
const { logger } = require('./logger');

const EMAIL = /^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$/;

const smtpConfigured = () => Boolean(
  process.env.SMTP_HOST
  && process.env.SMTP_FROM
  && process.env.APP_BASE_URL
);

const resetLink = (token) => {
  if (!/^[a-f0-9]{64}$/i.test(String(token || ''))) {
    return null;
  }

  const base = String(process.env.APP_BASE_URL || '').replace(/\/$/, '');
  if (!/^https?:\/\/\S+$/i.test(base) || /[\r\n]/.test(base)) {
    return null;
  }

  return `${base}/reset?token=${token}`;
};

const resetMessage = ({ email, token }) => {
  const url = resetLink(token);
  if (!url || !EMAIL.test(email) || /[\r\n]/.test(email)) {
    return null;
  }

  const from = String(process.env.SMTP_FROM || '');
  if (!EMAIL.test(from) || /[\r\n]/.test(from)) {
    return null;
  }

  const body = [
    `From: <${from}>`,
    `To: <${email}>`,
    'Subject: Reset your password',
    'MIME-Version: 1.0',
    'Content-Type: text/plain; charset=utf-8',
    '',
    'Reset your password:',
    url,
    '',
    'This link expires in 30 minutes.',
    ''
  ].join('\r\n');

  return {
    from,
    to: email,
    text: body
  };
};

const assertSmtpToken = (value, label) => {
  const text = String(value || '');
  if (!text || /[\r\n]/.test(text)) {
    throw new Error(`Invalid ${label}`);
  }
  return text;
};

const createReader = (socket) => {
  let buffer = '';
  let pending = null;

  const pump = () => {
    if (!pending || !buffer.endsWith('\r\n')) {
      return;
    }

    const lines = buffer.split('\r\n').filter(Boolean);
    const last = lines[lines.length - 1] || '';
    if (!/^\d{3} /.test(last)) {
      return;
    }

    const resolve = pending.resolve;
    pending = null;
    const text = buffer;
    buffer = '';
    resolve({ code: Number(last.slice(0, 3)), text });
  };

  const onData = (chunk) => {
    buffer += chunk.toString('utf8');
    pump();
  };
  const onError = (err) => {
    if (!pending) {
      return;
    }
    const reject = pending.reject;
    pending = null;
    reject(err);
  };
  const onClose = () => {
    if (!pending) {
      return;
    }
    const reject = pending.reject;
    pending = null;
    reject(new Error('SMTP connection closed'));
  };

  socket.on('data', onData);
  socket.on('error', onError);
  socket.on('close', onClose);

  return {
    read() {
      return new Promise((resolve, reject) => {
        pending = { resolve, reject };
        pump();
      });
    },
    detach() {
      socket.off('data', onData);
      socket.off('error', onError);
      socket.off('close', onClose);
    }
  };
};

const expectCode = (reply, codes) => {
  if (!codes.includes(reply.code)) {
    throw new Error(`SMTP ${reply.code}`);
  }
};

const command = async (socket, read, line) => {
  assertSmtpToken(line, 'SMTP command');
  socket.write(`${line}\r\n`);
  return read();
};

const openSocket = (host, port, implicitTls) => new Promise((resolve, reject) => {
  const socket = implicitTls
    ? tls.connect({ host, port, servername: host })
    : net.connect({ host, port });
  const reader = createReader(socket);
  const fail = (err) => {
    socket.destroy();
    reject(err);
  };
  socket.once('error', fail);
  socket.once(implicitTls ? 'secureConnect' : 'connect', () => {
    socket.off('error', fail);
    resolve({ socket, read: reader.read, detach: reader.detach });
  });
});

const upgradeTls = (socket, host) => new Promise((resolve, reject) => {
  const secure = tls.connect({ socket, servername: host });
  const reader = createReader(secure);
  secure.once('error', reject);
  secure.once('secureConnect', () => {
    secure.off('error', reject);
    resolve({ socket: secure, read: reader.read, detach: reader.detach });
  });
});

const deliver = async ({ from, to, text }) => {
  const host = assertSmtpToken(process.env.SMTP_HOST, 'SMTP host');
  if (!/^[A-Za-z0-9.-]+$/.test(host)) {
    throw new Error('Invalid SMTP host');
  }

  const port = Number.parseInt(process.env.SMTP_PORT || '587', 10);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error('Invalid SMTP port');
  }

  const implicitTls = process.env.SMTP_SECURE === 'true';
  const allowInsecure = process.env.NODE_ENV !== 'production'
    && process.env.SMTP_ALLOW_INSECURE === 'true';
  let { socket, read, detach } = await openSocket(host, port, implicitTls);
  socket.setTimeout(10000);
  socket.on('timeout', () => socket.destroy(new Error('SMTP timeout')));

  try {
    expectCode(await read(), [220]);
    let ehlo = await command(socket, read, 'EHLO express-mvc');
    expectCode(ehlo, [250]);

    if (!implicitTls && /STARTTLS/i.test(ehlo.text)) {
      expectCode(await command(socket, read, 'STARTTLS'), [220]);
      detach();
      ({ socket, read, detach } = await upgradeTls(socket, host));
      socket.setTimeout(10000);
      ehlo = await command(socket, read, 'EHLO express-mvc');
      expectCode(ehlo, [250]);
    } else if (!implicitTls && !allowInsecure) {
      throw new Error('SMTP server did not offer STARTTLS');
    }

    const user = process.env.SMTP_USER || '';
    if (user) {
      assertSmtpToken(user, 'SMTP user');
      assertSmtpToken(process.env.SMTP_PASSWORD || '', 'SMTP password');
      expectCode(await command(socket, read, 'AUTH LOGIN'), [334]);
      expectCode(await command(socket, read, Buffer.from(user).toString('base64')), [334]);
      expectCode(
        await command(socket, read, Buffer.from(process.env.SMTP_PASSWORD || '').toString('base64')),
        [235]
      );
    }

    expectCode(await command(socket, read, `MAIL FROM:<${from}>`), [250]);
    expectCode(await command(socket, read, `RCPT TO:<${to}>`), [250, 251]);
    expectCode(await command(socket, read, 'DATA'), [354]);
    const stuffed = text.split(/\r\n/).map((line) => (line.startsWith('.') ? `.${line}` : line)).join('\r\n');
    socket.write(`${stuffed}\r\n.\r\n`);
    expectCode(await read(), [250]);
    try {
      await command(socket, read, 'QUIT');
    } catch (err) {
      logger.error(`SMTP quit failed: ${err.message}`);
    }
  } finally {
    socket.destroy();
  }
};

const sendPasswordReset = async ({ email, token }) => {
  const message = smtpConfigured() ? resetMessage({ email, token }) : null;
  if (!message) {
    return false;
  }

  try {
    await deliver(message);
    return true;
  } catch (err) {
    logger.error(`Password reset email failed: ${err.message}`);
    return false;
  }
};

module.exports = {
  smtpConfigured,
  resetLink,
  resetMessage,
  sendPasswordReset
};
