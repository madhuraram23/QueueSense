-- QueueSense MySQL Schema
-- Run this script on MySQL Server if initializing manually:
--   mysql -u root -p < schema.sql

CREATE DATABASE IF NOT EXISTS queuesense
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE queuesense;

CREATE TABLE IF NOT EXISTS users (
  id INT AUTO_INCREMENT PRIMARY KEY,
  name VARCHAR(120) NOT NULL,
  phone_email VARCHAR(191) NOT NULL UNIQUE,
  password_hash VARCHAR(255) NULL,
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS admins (
  id INT AUTO_INCREMENT PRIMARY KEY,
  username VARCHAR(80) NOT NULL UNIQUE,
  password_hash VARCHAR(255) NOT NULL,
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS services (
  id INT AUTO_INCREMENT PRIMARY KEY,
  name VARCHAR(120) NOT NULL UNIQUE,
  avg_service_minutes INT NOT NULL DEFAULT 5,
  status ENUM('active', 'paused') NOT NULL DEFAULT 'active'
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS tokens (
  id INT AUTO_INCREMENT PRIMARY KEY,
  token_no INT NOT NULL,
  token_date DATE NOT NULL,
  user_id INT NOT NULL,
  service_id INT NOT NULL,
  status ENUM('waiting', 'serving', 'completed', 'cancelled', 'skipped') NOT NULL DEFAULT 'waiting',
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  served_at DATETIME NULL,
  completed_at DATETIME NULL,
  CONSTRAINT fk_tokens_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
  CONSTRAINT fk_tokens_service FOREIGN KEY (service_id) REFERENCES services(id) ON DELETE CASCADE,
  CONSTRAINT uq_service_date_token UNIQUE (service_id, token_date, token_no),
  INDEX idx_tokens_service_date_status (service_id, token_date, status),
  INDEX idx_tokens_user_service_status (user_id, service_id, status)
) ENGINE=InnoDB;
