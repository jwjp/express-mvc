const path = require('path');
const session = require('express-session');
const FileStore = require('session-file-store')(session);
const { getRedisClient, closeRedis } = require('./redisClient');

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

module.exports = {
  createSessionStore,
  closeSessionStore
};
