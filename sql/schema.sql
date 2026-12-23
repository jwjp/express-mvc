-- Sample schema for model/users.js and /users/sample.
-- mysql -u root -p sample < sql/schema.sql

CREATE TABLE IF NOT EXISTS foo (
  id INT UNSIGNED NOT NULL AUTO_INCREMENT,
  message VARCHAR(255) NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS bar (
  id INT UNSIGNED NOT NULL AUTO_INCREMENT,
  foo_id INT UNSIGNED NOT NULL,
  comment VARCHAR(255) NOT NULL,
  created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  KEY idx_bar_foo_id (foo_id),
  CONSTRAINT fk_bar_foo FOREIGN KEY (foo_id) REFERENCES foo (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
