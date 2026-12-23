const { db } = require('../modules/db');

const findByUsername = async (username) => {
  const rows = await db(
    'SELECT id, username, password_hash FROM users WHERE username = ? LIMIT 1',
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

module.exports = {
  findByUsername,
  createAccount
};
