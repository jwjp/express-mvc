# Express MVC 🚀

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
    - Session management with file store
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
- MySQL (optional)

## 📦 Installation

```shell script
# Clone the repository
git clone https://github.com/jiwonio/express-mvc.git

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

The default smoke test does not need MySQL. It covers the login page, closed registration, and password hashing.

```shell script
RUN_DB_TESTS=true npm run test:db
```

The database smoke test applies `sql/schema.sql` to `DB_NAME=sample`, then registers an account, signs in, and calls `/users/sample`. It deletes the rows it created. GitHub Actions runs both tests.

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
```


## 🔍 Optional Enhancements

The following features are prepared but optional:

- HTTPS support via Nginx reverse proxy
- Caching layer
- A shared session store when you need more than one process

## 🛡 Security Features

- Helmet.js for security headers
- Rate limiting: 100 requests per 15 minutes
- Speed limiting: Delay after 50 requests
- Session management with FileStore
- CORS allowlist via `CORS_ORIGINS`
- JSON and form payload size limits

In production, set `SESSION_SECRET` to a strong non-default value. If the app runs behind a reverse proxy that terminates HTTPS, set `TRUST_PROXY` to the proxy hop count, for example `1`.

Session state is stored in local files. The production PM2 app is one fork. Switch to cluster mode only after replacing that store with a shared store.

`ALLOWED_IPS` is optional. Each entry must match `req.ip` exactly and may bypass authentication. A wildcard is not accepted.

Set `AUTH_ENABLED=true` to require `req.session.user_id` outside `/`, `/health`, `/login`, `/register`, `/api/auth/login`, `/api/auth/logout`, `/api/auth/register`, and the static asset prefixes. `/api` and `/users` then return 401 JSON. Other pages redirect to `/login`.

`GET /login` and `POST /login` sign in against the `users` table. `POST /api/auth/login` takes the same username and password as JSON. `POST /api/auth/logout` clears the session. Passwords are stored with scrypt. A username is 3 to 32 letters, numbers, or underscores, and a password is 8 to 72 characters.

Set `ALLOW_REGISTRATION=true` to open `/register` and `POST /api/auth/register`. Leave it false in production after the first account exists.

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
