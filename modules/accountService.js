const crypto = require('node:crypto');
const {
  findByUsername,
  createAccount,
  updatePassword,
  saveResetToken,
  findValidReset,
  deleteResetTokens
} = require('../model/accounts');
const { destroyUserSessions } = require('./sessionStore');
const { sendPasswordReset } = require('./mailer');
const { DUMMY_HASH, hashPassword, verifyPassword } = require('./password');

const registrationAllowed = () => process.env.ALLOW_REGISTRATION === 'true';

const authenticate = async (username, password) => {
  const account = await findByUsername(username);
  const stored = account ? account.password_hash : DUMMY_HASH;
  const matches = await verifyPassword(password, stored);

  if (!account || !matches) {
    return null;
  }

  return {
    id: account.id,
    username: account.username,
    role: account.role || 'member'
  };
};

const registerAccount = async (username, password, email = null) => {
  const passwordHash = await hashPassword(password);
  return createAccount(username, passwordHash, email || null);
};

const establishSession = (req, user) => new Promise((resolve, reject) => {
  req.session.regenerate((err) => {
    if (err) {
      return reject(err);
    }

    req.session.user_id = user.id;
    req.session.username = user.username;
    req.session.role = user.role || 'member';
    req.session.save((saveErr) => (saveErr ? reject(saveErr) : resolve()));
  });
});

const hashToken = (token) => crypto.createHash('sha256').update(token).digest('hex');

const resetDebugEnabled = () => process.env.NODE_ENV !== 'production'
  && process.env.PASSWORD_RESET_DEBUG === 'true';

const issuePasswordReset = async (username) => {
  const account = await findByUsername(username);
  if (!account) {
    return null;
  }

  const token = crypto.randomBytes(32).toString('hex');
  await saveResetToken(account.id, hashToken(token));
  await sendPasswordReset({ email: account.email, token });
  return token;
};

const resetPassword = async (token, password) => {
  if (typeof token !== 'string' || !/^[a-f0-9]{64}$/i.test(token)) {
    return null;
  }

  const row = await findValidReset(hashToken(token));
  if (!row) {
    return null;
  }

  await updatePassword(row.userId, await hashPassword(password));
  await deleteResetTokens(row.userId);
  await destroyUserSessions(row.userId);
  return { id: row.userId, username: row.username };
};

const clearSession = (req, res) => new Promise((resolve, reject) => {
  const name = process.env.SESSION_NAME || 'sid';
  req.session.destroy((err) => {
    res.clearCookie(name, { path: '/' });
    if (err) {
      return reject(err);
    }
    resolve();
  });
});

module.exports = {
  registrationAllowed,
  authenticate,
  registerAccount,
  establishSession,
  clearSession,
  issuePasswordReset,
  resetPassword,
  resetDebugEnabled
};
