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

const renderRegister = ({ error = '', username = '', email = '' } = {}) => page({
  title: 'Create account',
  body: `<h1>Create account</h1>
${error ? `<p class="error">${escapeHtml(error)}</p>` : ''}
<form method="post" action="/register">
  <label>Username <input name="username" autocomplete="username" required value="${escapeHtml(username)}"></label>
  <label>Email <input name="email" type="email" autocomplete="email" value="${escapeHtml(email)}"></label>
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
  registered: 'Account created. Sign in.',
  reset: 'Password updated. Sign in.'
};

const validCredentials = (username, password) => /^[A-Za-z0-9_]{3,32}$/.test(username)
  && password.length >= 8
  && password.length <= 72;

const validEmail = (email) => /^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$/.test(email)
  && email.length <= 254;

const renderHome = ({ username = '', role = '' } = {}) => {
  const signedIn = username
    ? `<p>Signed in as ${escapeHtml(username)} (${escapeHtml(role || 'member')}).</p>
<form method="post" action="/logout">
  <button type="submit">Sign out</button>
</form>`
    : '<p><a href="/login">Login</a></p>';

  return page({
    title: 'Express',
    body: `<h1>Express</h1>
<p>Welcome to Express</p>
${signedIn}`
  });
};

const renderForgot = ({ error = '', notice = '' } = {}) => page({
  title: 'Reset password',
  body: `<h1>Reset password</h1>
${error ? `<p class="error">${escapeHtml(error)}</p>` : ''}
${notice ? `<p>${escapeHtml(notice)}</p>` : ''}
<form method="post" action="/forgot">
  <label>Username <input name="username" autocomplete="username" required></label>
  <button type="submit">Send reset link</button>
</form>
<p><a href="/login">Sign in</a></p>`
});

const renderReset = ({ token = '', error = '' } = {}) => page({
  title: 'Choose a new password',
  body: `<h1>Choose a new password</h1>
${error ? `<p class="error">${escapeHtml(error)}</p>` : ''}
<form method="post" action="/reset">
  <input type="hidden" name="token" value="${escapeHtml(token)}">
  <label>New password <input name="password" type="password" autocomplete="new-password" required></label>
  <button type="submit">Update password</button>
</form>`
});

const renderAdmin = ({ username = '', role = '', notice = '', accounts = [] } = {}) => {
  const rows = accounts.map((account) => {
    const own = account.username === username;
    const form = own
      ? ''
      : `<form method="post" action="/admin/role">
  <input type="hidden" name="username" value="${escapeHtml(account.username)}">
  <select name="role">
    <option value="member"${account.role === 'member' ? ' selected' : ''}>member</option>
    <option value="admin"${account.role === 'admin' ? ' selected' : ''}>admin</option>
  </select>
  <button type="submit">Save</button>
</form>`;

    return `<tr>
  <td>${escapeHtml(account.username)}</td>
  <td>${escapeHtml(account.email || '')}</td>
  <td>${escapeHtml(account.role)}</td>
  <td>${form}</td>
</tr>`;
  }).join('');

  return page({
    title: 'Admin',
    body: `<h1>Admin</h1>
<p>Signed in as ${escapeHtml(username)} (${escapeHtml(role)}).</p>
${notice ? `<p>${escapeHtml(notice)}</p>` : ''}
<table>
  <thead><tr><th>Username</th><th>Email</th><th>Role</th><th></th></tr></thead>
  <tbody>${rows}</tbody>
</table>`
  });
};

module.exports = {
  renderMessage,
  renderLogin,
  renderRegister,
  renderHome,
  renderForgot,
  renderReset,
  renderAdmin,
  LOGIN_ERRORS,
  LOGIN_NOTICES,
  validCredentials,
  validEmail
};
