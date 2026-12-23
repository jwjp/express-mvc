const express = require('express');
const router = express.Router();
const { issuePasswordReset } = require('../modules/accountService');
const { renderForgot } = require('../modules/authPages');

const ISSUED = 'If the account exists, a reset link was issued.';

router.get('/', (req, res) => {
  res.set('Cache-Control', 'no-store');
  res.type('html').send(renderForgot());
});

router.post('/', async (req, res, next) => {
  const username = String(req.body?.username || '').trim();
  if (!/^[A-Za-z0-9_]{3,32}$/.test(username)) {
    res.status(400);
    res.set('Cache-Control', 'no-store');
    return res.type('html').send(renderForgot({
      error: 'Check the username.'
    }));
  }

  try {
    await issuePasswordReset(username);
    res.set('Cache-Control', 'no-store');
    return res.type('html').send(renderForgot({ notice: ISSUED }));
  } catch (err) {
    return next(err);
  }
});

module.exports = router;
