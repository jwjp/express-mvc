# Express MVC 🚀

> **This project moved to [express-ejs](https://github.com/jwjp/express-ejs).** Redis sessions, the cache, `/health`, role management, and signing out everywhere after a password reset are part of it now. Use `express-ejs` for new projects. The databases are not compatible: this project has usernames and scrypt hashes, `express-ejs` has email addresses and bcrypt hashes.

A robust MVC-style boilerplate for Express.js applications with built-in security, logging, and performance optimizations.

## 🌟 Features

- **MVC Architecture**
    - Clear separation of concerns with Models, Views, and Controllers
    - Dynamic controller loading system
    - Static file serving for views

- **Security First 🔒**
    - Helmet.js integration
    - Configurable CORS allowlist
    - Rate limiting
    - Speed limiting
    - Session management with a file store, or Redis when `SESSION_STORE=redis`
    - Request payload size limits

- **Advanced Logging 📝**
    - Winston logger with daily rotate
    - Morgan HTTP request logging
    - Separate log files for different environments

- **Performance Optimized ⚡**
    - Express 5.1.0
    - Built-in rate limiting
    - Speed limiting for DDoS protection
    - Static file serving
    - Optional response cache in memory or Redis

## 📁 Project Structure

```
express-mvc/
├── bin/
│   └── www           # Application entry point
├── controller/       # Route controllers
├── logs/             # Application logs
├── middleware/       # Custom middleware
├── model/            # Data models
├── modules/          # Reusable modules
├── sessions/         # Session storage
├── sql/
│   └── schema.sql    # Optional sample schema for /users/sample
└── view/             # Static files
    ├── images/
    ├── javascripts/
    └── stylesheets/
```


## 🛠 Prerequisites

- Node.js >= 18
- PM2 (for production deployment)
- MySQL (optional, required for accounts and `/users/sample`)
- Redis (optional, for a shared session store and cache)

## 📦 Installation

```shell script
# Clone the repository
git clone https://github.com/jwjp/express-mvc.git

# Install dependencies
npm install

# Create .env file
cp .env.example .env
```


## 🚀 Running the Application

### Development Mode
```shell script
pm2 start ecosystem.config.js --only express-mvc/development
```

### Test
```shell script
npm test
```

The default smoke test does not need MySQL. It covers the login page, closed registration, password hashing, the home page, and the admin redirect.

```shell script
RUN_DB_TESTS=true npm run test:db
```

The database smoke test applies `sql/schema.sql` to `DB_NAME=sample`, then registers an account, signs in, checks roles, resets a password, and calls `/users/sample`. It deletes the rows it created.

```shell script
RUN_REDIS_TESTS=true npm run test:redis
```

The Redis smoke test needs MySQL (`DB_NAME=sample`) and `REDIS_URL` (default `redis://127.0.0.1:6379`). It checks that a login creates a `sess:` key and that sample reads use `cache:` keys. GitHub Actions runs all three tests.

### Production Mode
```shell script
pm2 start ecosystem.config.js --only express-mvc/production
```


## 🔧 Configuration

The application can be configured through environment variables in `.env`:

```
DB_HOST=localhost
DB_PORT=3306
DB_ALLOW_PUBLIC_KEY_RETRIEVAL=true
DB_NAME=sample
DB_USERNAME=root
DB_PASSWORD=root
SESSION_SECRET=change-me-to-a-long-random-secret
CORS_ORIGINS=http://localhost:3000
TRUST_PROXY=
RATE_LIMIT=100
SLOW_DOWN_AFTER=50
SLOW_DOWN_DELAY_MS=2000
JSON_LIMIT=1mb
FORM_LIMIT=1mb
ALLOWED_IPS=
AUTH_ENABLED=false
ALLOW_REGISTRATION=false
QUERY_LOG_ENABLED=false
SESSION_STORE=file
REDIS_URL=redis://127.0.0.1:6379
CACHE_STORE=memory
CACHE_TTL_SECONDS=30
PASSWORD_RESET_DEBUG=false
SMTP_HOST=
SMTP_PORT=587
SMTP_SECURE=false
SMTP_USER=
SMTP_PASSWORD=
SMTP_FROM=
APP_BASE_URL=http://localhost:3000
```


## 🔍 Optional Enhancements

The following features are prepared but optional:

- HTTPS support via Nginx reverse proxy

## 🛡 Security Features

- Helmet.js for security headers
- Rate limiting: 100 requests per 15 minutes
- Speed limiting: Delay after 50 requests
- Session management with FileStore, or Redis when `SESSION_STORE=redis`
- CORS allowlist via `CORS_ORIGINS`
- JSON and form payload size limits

In production, set `SESSION_SECRET` to a strong non-default value. If the app runs behind a reverse proxy that terminates HTTPS, set `TRUST_PROXY` to the proxy hop count, for example `1`.

Session state defaults to local files (`SESSION_STORE=file`). The production PM2 app is one fork. `express-mvc/production-redis` is a separate PM2 app that runs two cluster workers with `SESSION_STORE=redis`. Raise `instances` on that app only. The process sends PM2 `ready` after it listens. The app warns if cluster mode is on while the store is still files.

`ALLOWED_IPS` is optional. Each entry must match `req.ip` exactly and may bypass authentication. A wildcard is not accepted.

Set `AUTH_ENABLED=true` to require `req.session.user_id` outside `/`, `/health`, `/login`, `/logout`, `/register`, `/forgot`, `/reset`, `/api/auth/login`, `/api/auth/logout`, `/api/auth/register`, `/api/auth/forgot`, `/api/auth/reset`, and the static asset prefixes. `/api` and `/users` then return 401 JSON. Other pages redirect to `/login`.

`GET /` shows a Login link, or the signed-in username, role, and a Sign out button that posts to `/logout`. `GET /login` and `POST /login` sign in against the `users` table. `POST /api/auth/login` takes the same username and password as JSON. `POST /api/auth/logout` clears the session for API clients. Passwords are stored with scrypt. A username is 3 to 32 letters, numbers, or underscores, and a password is 8 to 72 characters.

Set `ALLOW_REGISTRATION=true` to open `/register` and `POST /api/auth/register`. Email is optional. Leave registration false in production after the first account exists.

Accounts have `users.role`, which defaults to `member`. The session stores that role at login. While `AUTH_ENABLED=true`, `/users/sample` requires `member` or `admin`. `GET /admin` always requires `admin`. The page lists accounts, and an admin can change another account's role. That signs the other account out. An admin cannot change their own role. Databases created before these columns need `ALTER TABLE users ADD COLUMN role VARCHAR(16) NOT NULL DEFAULT 'member';` and `ALTER TABLE users ADD COLUMN email VARCHAR(254) NULL;` plus a unique key on `email`.

`GET /forgot` and `POST /forgot` accept a username and always answer "If the account exists, a reset link was issued." `POST /api/auth/forgot` does the same. When `SMTP_HOST`, `SMTP_FROM`, `APP_BASE_URL`, and the account email are set, the reset link is emailed. `SMTP_SECURE=true` uses implicit TLS. Otherwise the server must offer STARTTLS. The raw token is returned as `data.resetToken` only when `NODE_ENV` is not `production` and `PASSWORD_RESET_DEBUG=true`. `POST /api/auth/reset` and the `/reset` form set a new password when the token is valid, then remove every session for that account. Tokens expire after 30 minutes. `GET /` is rendered by the home controller.

`CACHE_STORE` is `memory` (default), `redis`, or `none`. Sample list and count queries are cached for `CACHE_TTL_SECONDS` (default 30) and cleared after a sample row is created.

`GET /health` stays public and is excluded from rate limiting.

Set `QUERY_LOG_ENABLED=true` only when non-SELECT SQL logging is acceptable for the environment.

Apply `sql/schema.sql` before using `/users/sample` or login. `DB_HOST`, `DB_NAME`, and `DB_USERNAME` are required at the first query. `DB_PORT` defaults to 3306.

`DB_ALLOW_PUBLIC_KEY_RETRIEVAL=true` lets mysql2 fetch the server RSA key over a non-TLS connection. Use it for a trusted local or Docker MySQL. Leave it unset when the database connection uses TLS.

## 📝 Logging

Logs are automatically rotated daily and stored in the `logs` directory:
- Access logs
- Error logs
- Application logs

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## 📄 License

This project is licensed under the UNLICENSE - see the LICENSE file for details.
