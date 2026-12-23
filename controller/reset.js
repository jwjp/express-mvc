const express = require('express');
const router = express.Router();
const { clearSession, resetPassword } = require('../modules/accountService');
const { renderReset, validCredentials } = require('../modules/authPages');

router.get('/', (req, res) => {
  const token = typeof req.query.token === 'string' ? req.query.token : '';
  if (!/^[a-f0-9]{64}$/i.test(token)) {
    return res.status(400).type('html').send(renderReset({
      error: 'This reset link is invalid.'
    }));
  }

  res.set('Cache-Control', 'no-store');
  return res.type('html').send(renderReset({ token }));
});

router.post('/', async (req, res, next) => {
  const token = String(req.body?.token || '');
  const password = String(req.body?.password || '');

  if (!validCredentials('valid_user', password) || !/^[a-f0-9]{64}$/i.test(token)) {
    return res.status(400).type('html').send(renderReset({
      token,
      error: 'Choose a password of 8 to 72 characters.'
    }));
  }

  try {
    const user = await resetPassword(token, password);
    if (!user) {
      return res.status(400).type('html').send(renderReset({
        error: 'This reset link is invalid.'
      }));
    }
    if (req.session?.user_id && Number(req.session.user_id) === Number(user.id)) {
      await clearSession(req, res);
    }
    return res.redirect('/login?notice=reset');
  } catch (err) {
    return next(err);
  }
});

module.exports = router;
