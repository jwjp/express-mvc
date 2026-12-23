const express = require('express');
const router = express.Router();
const { clearSession } = require('../modules/accountService');

router.post('/', async (req, res, next) => {
  try {
    await clearSession(req, res);
    return res.redirect('/');
  } catch (err) {
    return next(err);
  }
});

module.exports = router;
