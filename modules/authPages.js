const escapeHtml = (value) => String(value)
  .replace(/&/g, '&amp;')
  .replace(/</g, '&lt;')
  .replace(/>/g, '&gt;')
  .replace(/"/g, '&quot;')
  .replace(/'/g, '&#39;');

const page = ({ title, body }) => `<!DOCTYPE html>
<html>
<head>
  <meta charset="utf-8">
  <title>${escapeHtml(title)}</title>
  <link rel="stylesheet" href="/stylesheets/style.css">
</head>
<body>
${body}
<p><a href="/">Home</a></p>
</body>
</html>`;

const renderMessage = (message) => page({
  title: 'Express',
  body: `<p>${escapeHtml(message)}</p>`
});

const renderLogin = ({ error = '', notice = '', username = '', registrationAllowed = false } = {}) => {
  const alert = error
    ? `<p class="error">${escapeHtml(error)}</p>`
    : (notice ? `<p>${escapeHtml(notice)}</p>` : '');
  const registerLink = registrationAllowed
    ? '<p><a href="/register">Create an account</a></p>'
    : '';

  return page({
    title: 'Sign in',
    body: `<h1>Sign in</h1>
${alert}
<form method="post" action="/login">
  <label>Username <input name="username" autocomplete="username" required value="${escapeHtml(username)}"></label>
  <label>Password <input name="password" type="password" autocomplete="current-password" required></label>
  <button type="submit">Sign in</button>
</form>
${registerLink}`
  });
};

const renderRegister = ({ error = '', username = '' } = {}) => page({
  title: 'Create account',
  body: `<h1>Create account</h1>
${error ? `<p class="error">${escapeHtml(error)}</p>` : ''}
<form method="post" action="/register">
  <label>Username <input name="username" autocomplete="username" required value="${escapeHtml(username)}"></label>
  <label>Password <input name="password" type="password" autocomplete="new-password" required></label>
  <button type="submit">Create account</button>
</form>
<p><a href="/login">Sign in</a></p>`
});

const LOGIN_ERRORS = {
  empty_user: 'Sign in to continue.',
  invalid: 'Invalid username or password.'
};

const LOGIN_NOTICES = {
  registered: 'Account created. Sign in.'
};

const validCredentials = (username, password) => /^[A-Za-z0-9_]{3,32}$/.test(username)
  && password.length >= 8
  && password.length <= 72;

module.exports = {
  renderMessage,
  renderLogin,
  renderRegister,
  LOGIN_ERRORS,
  LOGIN_NOTICES,
  validCredentials
};
