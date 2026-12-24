<?php

namespace Doppar\Queue\Tests\Support;

use PDO;

/**
 * The queue tables as the package migrations define them, for SQLite tests.
 */
final class QueueSchema
{
    /**
     * The same tables as the migration produces on MySQL.
     */
    public static function createMysql(PDO $pdo): void
    {
        $pdo->exec("
            CREATE TABLE queue_jobs (
                id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
                queue VARCHAR(255) NOT NULL,
                payload LONGTEXT NOT NULL,
                attempts TINYINT UNSIGNED NOT NULL DEFAULT 0,
                priority SMALLINT NOT NULL DEFAULT 0,
                reserved_at INT UNSIGNED NULL,
                lease_expires_at INT UNSIGNED NULL,
                available_at INT UNSIGNED NOT NULL,
                unique_key VARCHAR(191) NULL,
                created_at INT UNSIGNED NOT NULL,
                UNIQUE KEY queue_jobs_unique_key_unique (unique_key),
                KEY idx_queue_jobs_queue (queue),
                KEY idx_queue_jobs_reserved_at (reserved_at)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        ");

        $pdo->exec("CREATE INDEX queue_jobs_claim_index ON queue_jobs (queue, priority DESC, id)");

        $pdo->exec("
            CREATE TABLE failed_jobs (
                id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
                connection VARCHAR(255) NOT NULL,
                queue VARCHAR(255) NOT NULL,
                payload LONGTEXT NOT NULL,
                exception LONGTEXT NOT NULL,
                failed_at INT UNSIGNED NOT NULL,
                KEY idx_failed_jobs_failed_at (failed_at)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        ");

        $pdo->exec("
            CREATE TABLE queue_workers (
                id VARCHAR(100) NOT NULL PRIMARY KEY,
                connection VARCHAR(100) NOT NULL,
                details TEXT NOT NULL,
                last_seen_at INT UNSIGNED NOT NULL
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        ");

        $pdo->exec("
            CREATE TABLE queue_controls (
                id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
                connection VARCHAR(100) NOT NULL,
                name VARCHAR(255) NOT NULL,
                value BIGINT NOT NULL DEFAULT 0,
                UNIQUE (connection, name)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        ");
    }

    /**
     * The same tables as the migration produces on PostgreSQL.
     */
    public static function createPgsql(PDO $pdo): void
    {
        $pdo->exec("
            CREATE TABLE queue_jobs (
                id BIGSERIAL PRIMARY KEY,
                queue VARCHAR(255) NOT NULL,
                payload TEXT NOT NULL,
                attempts SMALLINT NOT NULL DEFAULT 0,
                priority SMALLINT NOT NULL DEFAULT 0,
                reserved_at INTEGER NULL,
                lease_expires_at INTEGER NULL,
                available_at INTEGER NOT NULL,
                unique_key VARCHAR(191) NULL,
                created_at INTEGER NOT NULL
            )
        ");

        $pdo->exec("CREATE UNIQUE INDEX queue_jobs_unique_key_unique ON queue_jobs (unique_key)");
        $pdo->exec("CREATE INDEX idx_queue_jobs_queue ON queue_jobs (queue)");
        $pdo->exec("CREATE INDEX idx_queue_jobs_reserved_at ON queue_jobs (reserved_at)");

        $pdo->exec("CREATE INDEX queue_jobs_claim_index ON queue_jobs (queue, priority DESC, id)");

        $pdo->exec("
            CREATE TABLE failed_jobs (
                id BIGSERIAL PRIMARY KEY,
                connection VARCHAR(255) NOT NULL,
                queue VARCHAR(255) NOT NULL,
                payload TEXT NOT NULL,
                exception TEXT NOT NULL,
                failed_at INTEGER NOT NULL
            )
        ");

        $pdo->exec("CREATE INDEX idx_failed_jobs_failed_at ON failed_jobs (failed_at)");

        $pdo->exec("
            CREATE TABLE queue_workers (
                id VARCHAR(100) NOT NULL PRIMARY KEY,
                connection VARCHAR(100) NOT NULL,
                details TEXT NOT NULL,
                last_seen_at INTEGER NOT NULL
            )
        ");

        $pdo->exec("
            CREATE TABLE queue_controls (
                id BIGSERIAL PRIMARY KEY,
                connection VARCHAR(100) NOT NULL,
                name VARCHAR(255) NOT NULL,
                value BIGINT NOT NULL DEFAULT 0,
                UNIQUE (connection, name)
            )
        ");
    }

    public static function create(PDO $pdo): void
    {
        $pdo->exec("
            CREATE TABLE queue_jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                queue TEXT NOT NULL,
                payload TEXT NOT NULL,
                attempts INTEGER DEFAULT 0,
                priority INTEGER NOT NULL DEFAULT 0,
                reserved_at INTEGER,
                lease_expires_at INTEGER,
                available_at INTEGER NOT NULL,
                unique_key TEXT,
                created_at INTEGER NOT NULL
            )
        ");

        $pdo->exec("CREATE INDEX idx_queue_reserved ON queue_jobs(queue, reserved_at)");
        $pdo->exec("CREATE UNIQUE INDEX idx_queue_unique_key ON queue_jobs(unique_key)");

        $pdo->exec("CREATE INDEX queue_jobs_claim_index ON queue_jobs (queue, priority DESC, id)");

        $pdo->exec("
            CREATE TABLE failed_jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                connection TEXT NOT NULL,
                queue TEXT NOT NULL,
                payload TEXT NOT NULL,
                exception TEXT NOT NULL,
                failed_at INTEGER NOT NULL
            )
        ");

        $pdo->exec("CREATE INDEX idx_failed_at ON failed_jobs(failed_at)");

        $pdo->exec("
            CREATE TABLE queue_workers (
                id VARCHAR(100) NOT NULL PRIMARY KEY,
                connection VARCHAR(100) NOT NULL,
                details TEXT NOT NULL,
                last_seen_at INTEGER NOT NULL
            )
        ");

        $pdo->exec("
            CREATE TABLE queue_controls (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                connection VARCHAR(100) NOT NULL,
                name VARCHAR(255) NOT NULL,
                value INTEGER NOT NULL DEFAULT 0,
                UNIQUE (connection, name)
            )
        ");
    }

    /**
     * Drop every table the tests create, on MySQL and PostgreSQL.
     */
    public static function drop(PDO $pdo): void
    {
        $pdo->exec('DROP TABLE IF EXISTS queue_jobs, failed_jobs, queue_workers, queue_controls, my_jobs, my_failed');
    }
}
