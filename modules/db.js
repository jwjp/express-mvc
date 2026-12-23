// modules/db.js

const mysql = require('mysql2/promise');
const {createLogger} = require("./logger");
require('dotenv').config();

let pool = null;

// logging - !SELECT
const logQuery = (query, params) => {
  if (
    process.env.QUERY_LOG_ENABLED === 'true' &&
    typeof query === 'string' &&
    !query.trim().toUpperCase().startsWith('SELECT')
  ) {
    createLogger('query').info(mysql.format(query, params));
  }
};

// connection wrapper
const wrapConnection = (conn) => {
  if (conn.isWrapped) {
    return conn;
  }

  const originalExecute = conn.execute.bind(conn);
  conn.execute = async (...args) => {
    const [query, params] = args;
    logQuery(query, params);
    return originalExecute(...args);
  };

  conn.isWrapped = true;
  return conn;
};

const assertDbConfig = () => {
  const missing = ['DB_HOST', 'DB_NAME', 'DB_USERNAME'].filter((key) => !process.env[key]);

  if (missing.length > 0) {
    throw new Error(`Missing database configuration: ${missing.join(', ')}`);
  }
};

const getPool = () => {
  if (!pool) {
    assertDbConfig();
    pool = mysql.createPool({
      host: process.env.DB_HOST,
      database: process.env.DB_NAME,
      user: process.env.DB_USERNAME,
      password: process.env.DB_PASSWORD,
      port: Number.parseInt(process.env.DB_PORT || '3306', 10) || 3306,
      connectTimeout: 10000,
      allowPublicKeyRetrieval: process.env.DB_ALLOW_PUBLIC_KEY_RETRIEVAL === 'true',
      connectionLimit: 10,
      waitForConnections: true,
      enableKeepAlive: true,
      charset: 'utf8mb4',
      timezone: '+09:00',
      dateStrings: true
    });
  }
  return pool;
};

const db = async (sql, params = []) => {
  const conn = await getPool().getConnection();
  const wrappedConn = wrapConnection(conn);
  try {
    const [rows] = await wrappedConn.execute(sql, params);
    return rows;
  } finally {
    conn.release();
  }
};

const transaction = async (callback) => {
  const conn = await getPool().getConnection();
  const wrappedConn = wrapConnection(conn);
  await wrappedConn.beginTransaction();

  try {
    const result = await callback(wrappedConn);
    await wrappedConn.commit();
    return result;
  } catch (err) {
    await wrappedConn.rollback();
    throw err;
  } finally {
    conn.release();
  }
};

const executeRaw = async (sql) => {
  const conn = await getPool().getConnection();
  try {
    const [rows] = await conn.query(sql);
    return rows;
  } finally {
    conn.release();
  }
};

const closePool = async () => {
  if (!pool) {
    return;
  }

  const current = pool;
  pool = null;
  await current.end();
};

module.exports = { db, transaction, executeRaw, closePool };
