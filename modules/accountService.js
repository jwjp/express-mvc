const { findByUsername, createAccount } = require('../model/accounts');
const { DUMMY_HASH, hashPassword, verifyPassword } = require('./password');

const registrationAllowed = () => process.env.ALLOW_REGISTRATION === 'true';

const authenticate = async (username, password) => {
  const account = await findByUsername(username);
  const stored = account ? account.password_hash : DUMMY_HASH;
  const matches = await verifyPassword(password, stored);

  if (!account || !matches) {
    return null;
  }

  return { id: account.id, username: account.username };
};

const registerAccount = async (username, password) => {
  const passwordHash = await hashPassword(password);
  return createAccount(username, passwordHash);
};

const establishSession = (req, user) => new Promise((resolve, reject) => {
  req.session.regenerate((err) => {
    if (err) {
      return reject(err);
    }

    req.session.user_id = user.id;
    req.session.username = user.username;
    req.session.save((saveErr) => (saveErr ? reject(saveErr) : resolve()));
  });
});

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
  clearSession
};
