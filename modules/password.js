const crypto = require('node:crypto');
const { promisify } = require('node:util');

const scrypt = promisify(crypto.scrypt);
const KEY_LENGTH = 64;
const DUMMY_HASH = `${'00'.repeat(16)}:${'00'.repeat(KEY_LENGTH)}`;

const hashPassword = async (password) => {
  const salt = crypto.randomBytes(16).toString('hex');
  const derived = await scrypt(password, salt, KEY_LENGTH);
  return `${salt}:${derived.toString('hex')}`;
};

const verifyPassword = async (password, stored) => {
  if (typeof stored !== 'string' || !stored.includes(':')) {
    return false;
  }

  const [salt, key] = stored.split(':');
  const keyBuf = Buffer.from(key, 'hex');
  if (keyBuf.length !== KEY_LENGTH) {
    return false;
  }

  const derived = await scrypt(password, salt, KEY_LENGTH);
  return crypto.timingSafeEqual(keyBuf, derived);
};

module.exports = {
  DUMMY_HASH,
  hashPassword,
  verifyPassword
};
