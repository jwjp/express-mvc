// Optional session gate. Mount it only when AUTH_ENABLED=true.
const { logger } = require("../modules/logger");

const parseList = (value) => (value || '')
  .split(',')
  .map(item => item.trim())
  .filter(Boolean);

const PUBLIC_PATHS = new Set([
  '/',
  '/health',
  '/login',
  '/logout',
  '/register',
  '/forgot',
  '/reset',
  '/api/auth/login',
  '/api/auth/logout',
  '/api/auth/register',
  '/api/auth/forgot',
  '/api/auth/reset'
]);

const PUBLIC_PREFIXES = [
  '/stylesheets/',
  '/fonts/',
  '/images/',
  '/javascripts/'
];

const normalizePath = (url) => {
  if (!url || url === '/') {
    return '/';
  }

  return url.length > 1 && url.endsWith('/') ? url.slice(0, -1) : url;
};

const isPublicPath = (url) => {
  if (PUBLIC_PATHS.has(url)) {
    return true;
  }

  return PUBLIC_PREFIXES.some(prefix => url.startsWith(prefix));
};

const isApiPath = (url) => url === '/api'
  || url.startsWith('/api/')
  || url === '/users'
  || url.startsWith('/users/');

const clientIp = (req) => req.ip || req.socket?.remoteAddress || '';

const authentication = (req, res, next) => {
  const url = normalizePath(req.path);

  if (url === '/login' && req.session?.user_id) {
    return res.redirect('/');
  }

  const allowedIps = parseList(process.env.ALLOWED_IPS);
  if (isPublicPath(url) || allowedIps.includes(clientIp(req))) {
    return next();
  }

  if (!req.session?.user_id) {
    logger.warn('No authentication information.');

    if (isApiPath(url)) {
      return res.status(401).json({
        success: false,
        message: 'No authentication information.'
      });
    }

    return res.redirect('/login?error=empty_user');
  }

  next();
};

module.exports = { authentication };
