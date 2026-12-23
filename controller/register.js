const express = require('express');
const router = express.Router();
const {
  registrationAllowed,
  registerAccount
} = require('../modules/accountService');
const { renderMessage, renderRegister, validCredentials, validEmail } = require('../modules/authPages');

router.use((req, res, next) => {
  if (!registrationAllowed()) {
    return res.status(404).type('html').send(renderMessage('Not found.'));
  }
  next();
});

router.get('/', (req, res) => {
  res.set('Cache-Control', 'no-store');
  res.type('html').send(renderRegister());
});

router.post('/', async (req, res, next) => {
  const username = String(req.body?.username || '').trim();
  const password = String(req.body?.password || '');
  const email = String(req.body?.email || '').trim().toLowerCase();

  if (!validCredentials(username, password) || (email && !validEmail(email))) {
    res.status(400);
    res.set('Cache-Control', 'no-store');
    return res.type('html').send(renderRegister({
      error: 'Use 3 to 32 letters, numbers, or underscores, a password of 8 to 72 characters, and a valid email or none.',
      username,
      email
    }));
  }

  try {
    const created = await registerAccount(username, password, email || null);
    if (created.conflict) {
      res.status(409);
      res.set('Cache-Control', 'no-store');
      return res.type('html').send(renderRegister({
        error: created.conflict === 'email' ? 'That email is taken.' : 'That username is taken.',
        username,
        email
      }));
    }

    return res.redirect('/login?notice=registered');
  } catch (err) {
    return next(err);
  }
});

module.exports = router;
