const { db } = require('../modules/db');

const findByUsername = async (username) => {
  const rows = await db(
    'SELECT id, username, password_hash, role FROM users WHERE username = ? LIMIT 1',
    [username]
  );
  return rows[0] || null;
};

const createAccount = async (username, passwordHash) => {
  try {
    const result = await db(
      'INSERT INTO users (username, password_hash) VALUES (?, ?)',
      [username, passwordHash]
    );
    return { id: result.insertId, username };
  } catch (err) {
    if (err && err.code === 'ER_DUP_ENTRY') {
      return null;
    }
    throw err;
  }
};

const updatePassword = async (userId, passwordHash) => {
  await db(
    'UPDATE users SET password_hash = ? WHERE id = ?',
    [passwordHash, userId]
  );
};

const setRole = async (userId, role) => {
  await db(
    'UPDATE users SET role = ? WHERE id = ?',
    [role, userId]
  );
};

const saveResetToken = async (userId, tokenHash) => {
  await db('DELETE FROM password_resets WHERE user_id = ?', [userId]);
  await db(
    `INSERT INTO password_resets (user_id, token_hash, expires_at)
     VALUES (?, ?, DATE_ADD(UTC_TIMESTAMP(), INTERVAL 30 MINUTE))`,
    [userId, tokenHash]
  );
};

const findValidReset = async (tokenHash) => {
  const rows = await db(
    `SELECT pr.user_id AS userId, u.username, u.role
     FROM password_resets pr
     INNER JOIN users u ON u.id = pr.user_id
     WHERE pr.token_hash = ? AND pr.expires_at > UTC_TIMESTAMP()
     LIMIT 1`,
    [tokenHash]
  );
  return rows[0] || null;
};

const deleteResetTokens = async (userId) => {
  await db('DELETE FROM password_resets WHERE user_id = ?', [userId]);
};

module.exports = {
  findByUsername,
  createAccount,
  updatePassword,
  setRole,
  saveResetToken,
  findValidReset,
  deleteResetTokens
};
