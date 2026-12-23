const express = require('express');
const router = express.Router();
const {
  authenticate,
  establishSession,
  registrationAllowed
} = require('../modules/accountService');
const {
  renderLogin,
  LOGIN_ERRORS,
  LOGIN_NOTICES,
  validCredentials
} = require('../modules/authPages');

const sendLogin = (res, status, view) => {
  res.status(status);
  res.set('Cache-Control', 'no-store');
  res.type('html').send(renderLogin({
    registrationAllowed: registrationAllowed(),
    ...view
  }));
};

router.get('/', (req, res) => {
  if (req.session?.user_id) {
    return res.redirect('/');
  }

  const errorKey = typeof req.query.error === 'string' ? req.query.error : '';
  const noticeKey = typeof req.query.notice === 'string' ? req.query.notice : '';
  sendLogin(res, 200, {
    error: LOGIN_ERRORS[errorKey] || '',
    notice: LOGIN_NOTICES[noticeKey] || ''
  });
});

router.post('/', async (req, res, next) => {
  const username = String(req.body?.username || '').trim();
  const password = String(req.body?.password || '');

  if (!validCredentials(username, password)) {
    return sendLogin(res, 400, {
      error: 'Check the username and password.',
      username
    });
  }

  try {
    const user = await authenticate(username, password);
    if (!user) {
      return sendLogin(res, 401, {
        error: LOGIN_ERRORS.invalid,
        username
      });
    }

    await establishSession(req, user);
    return res.redirect('/');
  } catch (err) {
    return next(err);
  }
});

module.exports = router;
