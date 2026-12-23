// models/users.js
const {db, transaction} = require("../modules/db");
const cache = require("../modules/cache");

/**
 * Sample
 */
const getFooBar = async ({ limit = 10, offset = 0, id = null } = {}) => {
  let sql = `
      SELECT
          b.id,
          b.foo_id,
          b.comment,
          b.created_at,
          f.message
      FROM bar b
               LEFT JOIN foo f ON b.foo_id = f.id
  `;

  const params = [];

  if (id !== null) {
    sql += ' WHERE b.id = ?';
    params.push(id);
  }

  sql += ' ORDER BY b.created_at DESC LIMIT ? OFFSET ?';
  params.push(limit, offset);

  const key = `foobar:${id === null ? 'all' : id}:${limit}:${offset}`;
  const cached = await cache.get(key);
  if (cached) {
    return cached;
  }

  const rows = await db(sql, params);
  await cache.set(key, rows);
  return rows;
};

/**
 * Sample
 */
const getTotalCount = async () => {
  const sql = `
      SELECT COUNT(*) as total
      FROM bar b
               LEFT JOIN foo f ON b.foo_id = f.id
  `;

  const key = 'foobar:count';
  const cached = await cache.get(key);
  if (cached !== null && cached !== undefined) {
    return cached;
  }

  const [result] = await db(sql);
  const total = Number(result.total);
  await cache.set(key, total);
  return total;
};

/**
 * Sample
 */
const createFoobar = async (fooData, barData) => {
  const created = await transaction(async (conn) => {
    const [fooResult] = await conn.execute(
      'INSERT INTO foo (message) VALUES (?)',
      [fooData.message]
    );

    const [barResult] = await conn.execute(
      'INSERT INTO bar (foo_id, comment) VALUES (?, ?)',
      [fooResult.insertId, barData.comment]
    );

    return {
      fooId: fooResult.insertId,
      barId: barResult.insertId
    };
  });

  await cache.delPrefix('foobar:');
  return created;
};

module.exports = {
  getFooBar,
  getTotalCount,
  createFoobar
};
