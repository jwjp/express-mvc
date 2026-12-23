// development mode
// pm2 start ecosystem.config.js --only express-mvc/development

// production mode
// pm2 start ecosystem.config.js --only express-mvc/production

module.exports = {
  apps : [
    {
      // development
      name   : "express-mvc/development",
      script : "./bin/www",
      exec_mode: "fork",
      instances: 1,
      time   : false,
      watch  : true,
      ignore_watch : [".*", "node_modules", "logs", "sessions"],
      autorestart: true,
      max_memory_restart : "300M",
      args: ["development"],
      env: {
        NODE_ENV: "development",
        NODE_NO_WARNINGS: "0", // display warning
        PORT: 3000,
        HOST: "0.0.0.0",
        DEBUG: "express-mvc:*"
      },
      wait_ready: true,
      kill_timeout: 5000,
      listen_timeout: 10000,
      restart_delay: 5000
    },
    {
      // production
      // FileStore is not safe in cluster mode. Keep instances at 1 unless
      // SESSION_STORE=redis is set, then you can raise instances.
      name   : "express-mvc/production",
      script : "./bin/www",
      exec_mode: "fork",
      instances: 1,
      time   : false,
      watch  : false,
      ignore_watch : [".*", "node_modules", "logs", "sessions"],
      autorestart: true,
      max_memory_restart : "300M",
      args: ["production"],
      env: {
        NODE_ENV: "production",
        NODE_NO_WARNINGS: "1",
        PORT: 3000,
        HOST: "0.0.0.0",
        DEBUG: "express-mvc:*"
      },
      wait_ready: true,
      kill_timeout: 5000,
      listen_timeout: 10000,
      restart_delay: 5000
    }
  ]
};