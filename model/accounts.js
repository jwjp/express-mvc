const { db } = require('../modules/db');

const findByUsername = async (username) => {
  const rows = await db(
    'SELECT id, username, email, password_hash, role FROM users WHERE username = ? LIMIT 1',
    [username]
  );
  return rows[0] || null;
};

const createAccount = async (username, passwordHash, email = null) => {
  try {
    const result = await db(
      'INSERT INTO users (username, password_hash, email) VALUES (?, ?, ?)',
      [username, passwordHash, email]
    );
    return { id: result.insertId, username, email };
  } catch (err) {
    if (err && err.code === 'ER_DUP_ENTRY') {
      const message = String(err.sqlMessage || err.message || '');
      return { conflict: message.includes('email') ? 'email' : 'username' };
    }
    throw err;
  }
};

const listAccounts = async (limit = 100) => db(
  'SELECT id, username, email, role FROM users ORDER BY id DESC LIMIT ?',
  [limit]
);

const setRoleByUsername = async (username, role) => {
  const rows = await db(
    'SELECT id FROM users WHERE username = ? LIMIT 1',
    [username]
  );
  if (!rows[0]) {
    return null;
  }

  await db(
    'UPDATE users SET role = ? WHERE id = ?',
    [role, rows[0].id]
  );
  return { id: rows[0].id, username };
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
  listAccounts,
  updatePassword,
  setRole,
  setRoleByUsername,
  saveResetToken,
  findValidReset,
  deleteResetTokens
};
