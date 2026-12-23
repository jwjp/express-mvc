const express = require('express');
const router = express.Router();
const { requireRoleAlways } = require('../middleware/authorization');
const { listAccounts, setRoleByUsername } = require('../model/accounts');
const { destroyUserSessions } = require('../modules/sessionStore');
const { renderAdmin, renderMessage } = require('../modules/authPages');

const ROLES = new Set(['member', 'admin']);

router.get('/', requireRoleAlways('admin'), async (req, res, next) => {
  try {
    const accounts = await listAccounts();
    res.set('Cache-Control', 'no-store');
    return res.type('html').send(renderAdmin({
      username: req.session?.username || '',
      role: req.session?.role || '',
      notice: req.query.notice === 'updated' ? 'Role updated.' : '',
      accounts
    }));
  } catch (err) {
    return next(err);
  }
});

router.post('/role', requireRoleAlways('admin'), async (req, res, next) => {
  const username = String(req.body?.username || '').trim();
  const role = String(req.body?.role || '');

  if (!/^[A-Za-z0-9_]{3,32}$/.test(username) || !ROLES.has(role)) {
    return res.status(400).type('html').send(renderMessage('Check the username and role.'));
  }

  if (username === req.session?.username) {
    return res.status(400).type('html').send(renderMessage('You cannot change your own role.'));
  }

  try {
    const updated = await setRoleByUsername(username, role);
    if (!updated) {
      return res.status(404).type('html').send(renderMessage('Not found.'));
    }

    await destroyUserSessions(updated.id);
    return res.redirect('/admin?notice=updated');
  } catch (err) {
    return next(err);
  }
});

module.exports = router;
