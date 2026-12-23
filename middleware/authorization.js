const { renderMessage } = require('../modules/authPages');

const wantsJson = (req) => {
  const url = req.originalUrl || '';
  return url.startsWith('/api') || url.startsWith('/users');
};

const enforceRole = (roles, always) => (req, res, next) => {
  if (!always && process.env.AUTH_ENABLED !== 'true') {
    return next();
  }

  const role = req.session?.role;
  if (!role) {
    if (wantsJson(req)) {
      return res.status(401).json({
        success: false,
        message: 'No authentication information.'
      });
    }
    return res.redirect('/login?error=empty_user');
  }

  if (!roles.includes(role)) {
    if (wantsJson(req)) {
      return res.status(403).json({
        success: false,
        message: 'Forbidden.'
      });
    }
    return res.status(403).type('html').send(renderMessage('Forbidden.'));
  }

  return next();
};

const requireRole = (...roles) => enforceRole(roles, false);
const requireRoleAlways = (...roles) => enforceRole(roles, true);

module.exports = {
  requireRole,
  requireRoleAlways
};
