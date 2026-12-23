const { readyRedis } = require('./redisClient');

const memory = new Map();

const kind = () => process.env.CACHE_STORE || 'memory';

const ttlSeconds = () => {
  const parsed = Number.parseInt(process.env.CACHE_TTL_SECONDS || '30', 10);
  return Number.isInteger(parsed) && parsed > 0 ? parsed : 30;
};

const get = async (key) => {
  if (kind() === 'none') {
    return null;
  }

  if (kind() === 'redis') {
    const client = await readyRedis();
    const raw = await client.get(`cache:${key}`);
    return raw ? JSON.parse(raw) : null;
  }

  if (kind() !== 'memory') {
    throw new Error(`Unknown CACHE_STORE: ${kind()}`);
  }

  const hit = memory.get(key);
  if (!hit) {
    return null;
  }
  if (hit.expiresAt <= Date.now()) {
    memory.delete(key);
    return null;
  }
  return hit.value;
};

const set = async (key, value, seconds = ttlSeconds()) => {
  if (kind() === 'none') {
    return;
  }

  const ttl = Number(seconds);
  if (kind() === 'redis') {
    const client = await readyRedis();
    await client.set(`cache:${key}`, JSON.stringify(value), { EX: Math.max(1, Math.ceil(ttl)) });
    return;
  }

  memory.set(key, {
    value,
    expiresAt: Date.now() + ttl * 1000
  });
};

const collectRedisKeys = async (match) => {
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

const delPrefix = async (prefix) => {
  if (kind() === 'none') {
    return;
  }

  if (kind() === 'redis') {
    const keys = await collectRedisKeys(`cache:${prefix}*`);
    if (keys.length > 0) {
      const client = await readyRedis();
      await client.del(keys);
    }
    return;
  }

  for (const key of memory.keys()) {
    if (key.startsWith(prefix)) {
      memory.delete(key);
    }
  }
};

const closeCache = async () => {
  memory.clear();
};

module.exports = {
  get,
  set,
  delPrefix,
  closeCache,
  ttlSeconds
};
