const express = require('express');
const { body, matchedData } = require('express-validator');
const router = express.Router();
const { validate } = require('../../middleware/validate');
const {
  authenticate,
  clearSession,
  establishSession,
  issuePasswordReset,
  registerAccount,
  registrationAllowed,
  resetDebugEnabled,
  resetPassword
} = require('../../modules/accountService');

const credentialRules = [
  body('username').trim().matches(/^[A-Za-z0-9_]{3,32}$/),
  body('password').isString().isLength({ min: 8, max: 72 })
];

router.post('/login', validate(credentialRules), async (req, res, next) => {
  try {
    const { username, password } = matchedData(req, { locations: ['body'] });
    const user = await authenticate(username, password);

    if (!user) {
      return res.error('Invalid username or password.', 401);
    }

    await establishSession(req, user);
    return res.success('Success', {
      userId: user.id,
      username: user.username
    });
  } catch (err) {
    return next(err);
  }
});

router.post('/logout', async (req, res, next) => {
  try {
    await clearSession(req, res);
    return res.success('Success');
  } catch (err) {
    return next(err);
  }
});

router.post('/register', (req, res, next) => {
  if (!registrationAllowed()) {
    return res.error('Not found.', 404);
  }
  return next();
}, validate(credentialRules), async (req, res, next) => {
  try {
    const { username, password } = matchedData(req, { locations: ['body'] });
    const created = await registerAccount(username, password);

    if (!created) {
      return res.error('That username is taken.', 409);
    }

    res.status(201);
    return res.success('Created.', {
      id: created.id,
      username: created.username
    });
  } catch (err) {
    return next(err);
  }
});

router.post('/forgot', validate([
  body('username').trim().matches(/^[A-Za-z0-9_]{3,32}$/)
]), async (req, res, next) => {
  try {
    const { username } = matchedData(req, { locations: ['body'] });
    const token = await issuePasswordReset(username);
    const data = token && resetDebugEnabled() ? { resetToken: token } : null;
    return res.success('If the account exists, a reset link was issued.', data);
  } catch (err) {
    return next(err);
  }
});

router.post('/reset', validate([
  body('token').matches(/^[a-f0-9]{64}$/i),
  body('password').isString().isLength({ min: 8, max: 72 })
]), async (req, res, next) => {
  try {
    const { token, password } = matchedData(req, { locations: ['body'] });
    const user = await resetPassword(token, password);
    if (!user) {
      return res.error('This reset link is invalid.', 400);
    }
    return res.success('Password updated.');
  } catch (err) {
    return next(err);
  }
});

module.exports = router;
