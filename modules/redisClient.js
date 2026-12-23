const { createClient } = require('redis');
const { logger } = require('./logger');

let client = null;
let connecting = null;

const getRedisClient = () => {
  if (client) {
    return client;
  }

  client = createClient({
    url: process.env.REDIS_URL || 'redis://127.0.0.1:6379'
  });
  client.on('error', (err) => {
    logger.error(`Redis error: ${err.message}`);
  });
  connecting = client.connect().catch((err) => {
    logger.error(`Redis connection failed: ${err.message}`);
    throw err;
  });
  return client;
};

const readyRedis = async () => {
  const current = getRedisClient();
  await connecting;
  return current;
};

const closeRedis = async () => {
  if (!client) {
    return;
  }

  const current = client;
  const pending = connecting;
  client = null;
  connecting = null;

  try {
    if (pending) {
      await pending.catch(() => {});
    }
    if (current.isOpen) {
      await current.quit();
    }
  } catch (err) {
    logger.error(`Redis close failed: ${err.message}`);
  }
};

module.exports = {
  getRedisClient,
  readyRedis,
  closeRedis
};
