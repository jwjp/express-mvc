const express = require('express');
const router = express.Router();
const {
  registrationAllowed,
  registerAccount
} = require('../modules/accountService');
const { renderMessage, renderRegister, validCredentials } = require('../modules/authPages');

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

  if (!validCredentials(username, password)) {
    res.status(400);
    res.set('Cache-Control', 'no-store');
    return res.type('html').send(renderRegister({
      error: 'Use 3 to 32 letters, numbers, or underscores, and a password of 8 to 72 characters.',
      username
    }));
  }

  try {
    const created = await registerAccount(username, password);
    if (!created) {
      res.status(409);
      res.set('Cache-Control', 'no-store');
      return res.type('html').send(renderRegister({
        error: 'That username is taken.',
        username
      }));
    }

    return res.redirect('/login?notice=registered');
  } catch (err) {
    return next(err);
  }
});

module.exports = router;
