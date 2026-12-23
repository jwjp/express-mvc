const fs = require('fs/promises');
const path = require('path');
const session = require('express-session');
const FileStore = require('session-file-store')(session);
const { getRedisClient, readyRedis, closeRedis } = require('./redisClient');

const TTL_SECONDS = 12 * 60 * 60;

const createSessionStore = () => {
  const kind = process.env.SESSION_STORE || 'file';

  if (kind === 'redis') {
    const RedisStore = require('connect-redis').default;
    return new RedisStore({
      client: getRedisClient(),
      prefix: 'sess:',
      ttl: TTL_SECONDS
    });
  }

  if (kind !== 'file') {
    throw new Error(`Unknown SESSION_STORE: ${kind}`);
  }

  return new FileStore({
    path: path.join(__dirname, '..', 'sessions'),
    retries: 0,
    ttl: TTL_SECONDS
  });
};

const closeSessionStore = () => closeRedis();

const sessionDir = () => path.join(__dirname, '..', 'sessions');

const sessionBelongsToUser = (raw, userId) => {
  try {
    const data = JSON.parse(raw);
    return Number(data.user_id) === Number(userId);
  } catch (err) {
    return false;
  }
};

const destroyFileSessions = async (userId) => {
  let names;
  try {
    names = await fs.readdir(sessionDir());
  } catch (err) {
    if (err.code === 'ENOENT') {
      return;
    }
    throw err;
  }

  await Promise.all(names.map(async (name) => {
    if (name !== path.basename(name)) {
      return;
    }

    const fullPath = path.join(sessionDir(), name);
    let raw;
    try {
      raw = await fs.readFile(fullPath, 'utf8');
    } catch (err) {
      return;
    }

    if (sessionBelongsToUser(raw, userId)) {
      await fs.rm(fullPath, { force: true });
    }
  }));
};

const collectKeys = async (match) => {
  const client = await readyRedis();
  const keys = [];
  for await (const key of client.scanIterator({ MATCH: match, COUNT: 100 })) {
    if (Array.isArray(key)) {
      keys.push(...key);
    } else {
      keys.push(key);
    }
  }
  return keys;
};

const destroyRedisSessions = async (userId) => {
  const client = await readyRedis();
  const keys = await collectKeys('sess:*');
  for (const key of keys) {
    const raw = await client.get(key);
    if (raw && sessionBelongsToUser(raw, userId)) {
      await client.del(key);
    }
  }
};

const destroyUserSessions = async (userId) => {
  const kind = process.env.SESSION_STORE || 'file';
  if (kind === 'redis') {
    return destroyRedisSessions(userId);
  }
  if (kind !== 'file') {
    throw new Error(`Unknown SESSION_STORE: ${kind}`);
  }
  return destroyFileSessions(userId);
};

module.exports = {
  createSessionStore,
  closeSessionStore,
  destroyUserSessions
};
