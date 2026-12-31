<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle\Internal;

use Componenta\Clock\UtcDateTimeCodec;
use Componenta\Queue\Exception\DeliveryLostException;
use Componenta\Queue\Exception\FailureNotFoundException;
use Componenta\Queue\Exception\FailureStateConflictException;
use Componenta\Queue\Exception\IndeterminateOperationException;
use Componenta\Queue\Exception\MessageConflictException;
use Componenta\Queue\Exception\TransportException;
use Componenta\Queue\Exception\UnsupportedFeatureException;
use Componenta\Queue\OperationOutcome;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\DriverInterface;
use Cycle\Database\Exception\StatementException\ConstrainException;
use DateTimeImmutable;
use DateTimeZone;
use PDOException;
use Throwable;

use function in_array;
use function str_starts_with;

/** @internal Owns transaction phases without borrowing the read driver or exposing native PDO. */
final class Connection
{
    public const string INSTALLATION_MARKER_PREFIX = 'componenta.queue.failure-store.v1:';

    public readonly Dialect $dialect;

    private readonly DriverInterface $driver;
    private ?string $schema = null;
    private bool $mysqlTablesVerified = false;

    public function __construct(DatabaseInterface $database, private readonly int $timeoutMilliseconds, ?Dialect $expected = null)
    {
        $this->driver = $database->getDriver(DatabaseInterface::WRITE);
        $this->dialect = Dialect::forDriver($this->driver->getType());
        if ($this->driver->isReadonly() || ($expected !== null && $this->dialect !== $expected)) {
            throw new UnsupportedFeatureException('The queue profile requires its corresponding writable Cycle driver.');
        }
        if ($this->dialect === Dialect::MySql && $timeoutMilliseconds < 1_000) {
            throw new UnsupportedFeatureException('MySQL lock timeouts require a budget of at least one second.');
        }
    }

    /**
     * @template T
     * @param callable():T $operation
     * @return T
     */
    public function transaction(callable $operation, bool $writes = true): mixed
    {
        if ($this->transactionLevelBeforeOperation() !== 0) {
            throw new TransportException('Ordinary queue operations cannot join an application transaction.');
        }

        $begun = false;
        $commitAttempted = false;
        $restoreTimeout = null;
        $failure = null;
        try {
            $restoreTimeout = $this->configureSessionTimeout();
            $isolation = $this->dialect === Dialect::Sqlite ? null : DriverInterface::ISOLATION_READ_COMMITTED;
            $begun = $this->driver->beginTransaction($isolation);
            if (!$begun) {
                throw new \RuntimeException('The database declined to begin a transaction.');
            }

            if ($this->dialect === Dialect::Postgres) {
                $this->row("SELECT set_config('statement_timeout', :timeout, true), set_config('lock_timeout', :lock_timeout, true),
                    set_config('DateStyle', 'ISO, YMD', true)", [
                    'timeout' => $this->timeoutMilliseconds . 'ms',
                    'lock_timeout' => $this->timeoutMilliseconds . 'ms',
                ]);
            }
            $this->validatePlatform();
            if ($writes) {
                $this->acquireSqliteWriteTransaction();
            }

            $result = $operation();
            $commitAttempted = true;
            if ($this->driver->getTransactionLevel() !== 1 || !$this->driver->commitTransaction()) {
                throw new \RuntimeException('The database did not confirm transaction commit.');
            }

            return $result;
        } catch (Throwable $error) {
            $failure = $this->transactionFailure($error, $begun, $commitAttempted);
            throw $failure;
        } finally {
            if ($restoreTimeout !== null) {
                try {
                    $this->execute($restoreTimeout);
                } catch (Throwable $restoreError) {
                    throw new IndeterminateOperationException(
                        'The borrowed database session could not be restored after the queue transaction.',
                        $failure === null ? $restoreError : new SessionRestoreFailure($failure, $restoreError),
                    );
                }
            }
        }
    }

    /**
     * @template T
     * @param callable():T $operation
     * @return T
     */
    public function stage(callable $operation): mixed
    {
        if ($this->transactionLevelBeforeOperation() < 1) {
            throw new TransportException('Transactional staging requires an active application transaction.');
        }
        // The application owns transaction settings, commit, rollback and recovery here.
        try {
            $this->validatePlatform();
            $this->acquireSqliteWriteTransaction();
            return $operation();
        } catch (TransportException | MessageConflictException | UnsupportedFeatureException | \InvalidArgumentException $error) {
            throw $error;
        } catch (Throwable $error) {
            throw new IndeterminateOperationException('Staging failed; the application must resolve or roll back its transaction.', $error);
        }
    }

    /** @param callable():void $operation */
    public function install(callable $operation): void
    {
        if ($this->dialect !== Dialect::MySql) {
            $this->transaction($operation, writes: false);
            return;
        }

        // MySQL DDL commits implicitly. An installation must never join a business transaction.
        if ($this->transactionLevelBeforeOperation() !== 0) {
            throw new TransportException('Queue schema installation cannot join an application transaction.');
        }
        try {
            $this->validatePlatform(installing: true);
            $existing = $this->row("SELECT COUNT(*) AS installed
                FROM information_schema.tables
                WHERE table_schema = :schema AND table_name IN ('queue_messages', 'queue_failures')", ['schema' => $this->schema]);
            if ($existing?->integer('installed') !== 0) {
                throw new TransportException('MySQL queue schema installation requires both queue table names to be unused.');
            }
        } catch (Throwable $error) {
            throw $this->transactionFailure($error, begun: false, commitAttempted: false);
        }

        try {
            $operation();
        } catch (Throwable $error) {
            throw new IndeterminateOperationException('MySQL schema installation was not confirmed. Inspect both queue tables before retrying.', $error);
        }
    }

    /** @param array<string,mixed> $parameters */
    public function row(string $sql, array $parameters = []): ?Row
    {
        if ($sql === '') {
            throw new \InvalidArgumentException('A database query cannot be empty.');
        }
        $statement = $this->driver->query($sql, $parameters);
        try {
            $row = $statement->fetch();
            return $row === false ? null : new Row($row);
        } finally {
            $statement->close();
        }
    }

    /**
     * @param array<string,mixed> $parameters
     * @return list<Row>
     */
    public function rows(string $sql, array $parameters = []): array
    {
        if ($sql === '') {
            throw new \InvalidArgumentException('A database query cannot be empty.');
        }
        $statement = $this->driver->query($sql, $parameters);
        try {
            $rows = [];
            foreach ($statement->fetchAll() as $row) {
                $rows[] = new Row($row);
            }
            return $rows;
        } finally {
            $statement->close();
        }
    }

    /** @param array<string,mixed> $parameters */
    public function execute(string $sql, array $parameters = []): int
    {
        if ($sql === '') {
            throw new \InvalidArgumentException('A database statement cannot be empty.');
        }
        return $this->driver->execute($sql, $parameters);
    }

    /**
     * A known single-row transition must not silently succeed when the
     * database suppresses the write (for example through a trigger).
     * @param array<string,mixed> $parameters
     */
    public function executeOne(string $sql, array $parameters): void
    {
        if ($this->execute($sql, $parameters) !== 1) {
            // Ordinary transactions roll back; a staged operation may already
            // have made earlier writes in its caller's transaction.
            throw new \UnexpectedValueException('The queue write did not affect exactly one row.');
        }
    }

    /** @param array<string,mixed> $parameters */
    public function insertMessage(string $sql, array $parameters): bool
    {
        if ($this->dialect !== Dialect::MySql) {
            return $this->row($sql . ' ON CONFLICT (queue_name, logical_id) DO NOTHING RETURNING row_id', $parameters) !== null;
        }

        try {
            $this->executeOne($sql, $parameters);
        } catch (ConstrainException $error) {
            $cause = $error->getPrevious();
            if ($cause instanceof PDOException && in_array($cause->errorInfo[1] ?? null, [1062, '1062'], true)) {
                // Inspect the exact logical publication under a lock in Store. A
                // duplicate is never silently accepted based on the error alone.
                return false;
            }
            throw $error;
        }

        return true;
    }

    public function table(string $name): string
    {
        if ($this->schema === null) {
            throw new \LogicException('A transaction must establish the configured database schema first.');
        }

        return $this->dialect->quote($this->schema) . '.' . $this->dialect->quote($name);
    }

    public function scope(string $queue): string
    {
        $row = match ($this->dialect) {
            Dialect::Postgres => $this->row("SELECT current_database() AS database, c.oid::text AS identity,
                obj_description(c.oid, 'pg_class') AS marker FROM pg_class AS c
                WHERE c.oid = CAST(:table AS regclass)", ['table' => $this->table('queue_failures')]),
            Dialect::MySql => $this->row("SELECT table_schema AS database_name, @@server_uuid AS identity, table_comment AS marker
                FROM information_schema.tables WHERE table_schema = :schema AND table_name = 'queue_failures'", ['schema' => $this->schema]),
            Dialect::Sqlite => $this->row("SELECT (SELECT file FROM pragma_database_list WHERE name = 'main') AS database_name,
                sql AS marker FROM main.sqlite_schema WHERE name = 'queue_failures' AND type = 'table'"),
        };
        $marker = $row?->nullableString('marker');
        $pattern = $this->dialect === Dialect::Sqlite
            ? '/CONSTRAINT "(componenta\.queue\.failure-store\.v1:[a-f0-9]{32})" CHECK/'
            : '/\A(componenta\.queue\.failure-store\.v1:[a-f0-9]{32})\z/';
        if ($row === null || $marker === null || preg_match($pattern, $marker, $match) !== 1) {
            throw new UnsupportedFeatureException('The failure table is missing its queue installation identity.');
        }

        // The original PostgreSQL cursor scope is part of the persisted cursor format.
        $database = $row->string($this->dialect === Dialect::Postgres ? 'database' : 'database_name');
        $identity = $this->dialect === Dialect::Sqlite ? 'sqlite' : $row->string('identity');

        return hash('sha256', $database . "\0" . $this->schema . "\0" . $identity . "\0" . $match[1] . "\0" . $queue);
    }

    public function now(): DateTimeImmutable
    {
        $row = $this->row($this->dialect->clockQuery());

        return ($row ?? throw new \UnexpectedValueException('The database clock returned no row.'))->instant('instant');
    }

    public function after(DateTimeImmutable $instant, int $milliseconds): DateTimeImmutable
    {
        if ($this->dialect === Dialect::Postgres) {
            $row = $this->row("SELECT to_char((CAST(:instant AS timestamptz) + CAST(:duration AS interval)) AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') AS instant", [
                'instant' => $this->format($instant), 'duration' => $milliseconds . ' milliseconds',
            ]);

            return ($row ?? throw new \UnexpectedValueException('The database timestamp calculation returned no row.'))->instant('instant');
        }

        // Add the duration to the database's clock reading using exact integer
        // arithmetic. Both new profiles store and compare UTC instants.
        $instant = $instant->setTimezone(new DateTimeZone('UTC'));
        $micros = (int) $instant->format('u') + ($milliseconds % 1_000) * 1_000;
        $seconds = $instant->getTimestamp() + intdiv($milliseconds, 1_000) + intdiv($micros, 1_000_000);
        $whole = $instant->setTimestamp($seconds);

        return $whole->setTime((int) $whole->format('G'), (int) $whole->format('i'), (int) $whole->format('s'), $micros % 1_000_000);
    }

    public function format(DateTimeImmutable $instant): string
    {
        return $this->dialect === Dialect::Postgres
            ? $instant->format('Y-m-d H:i:s.uP')
            : UtcDateTimeCodec::format($instant);
    }

    private function transactionLevelBeforeOperation(): int
    {
        try {
            // MySQL can connect while inspecting the transaction level.
            return $this->driver->getTransactionLevel();
        } catch (Throwable $error) {
            throw new TransportException('The queue could not inspect the database transaction before starting its operation.', OperationOutcome::NotApplied, $error);
        }
    }

    private function acquireSqliteWriteTransaction(): void
    {
        if ($this->dialect === Dialect::Sqlite) {
            // Cycle begins a deferred SQL transaction. Upgrade before reading
            // a candidate, while there is no queue snapshot or row to mutate.
            $this->execute('UPDATE ' . $this->table('queue_messages') . ' SET generation = generation WHERE 0');
        }
    }

    private function configureSessionTimeout(): ?string
    {
        if ($this->dialect === Dialect::Postgres) {
            return null;
        }

        [$query, $setting, $next] = match ($this->dialect) {
            Dialect::MySql => ['SELECT @@SESSION.innodb_lock_wait_timeout AS timeout', 'SET SESSION innodb_lock_wait_timeout = ', intdiv($this->timeoutMilliseconds, 1_000)],
            Dialect::Sqlite => ['PRAGMA busy_timeout', 'PRAGMA busy_timeout = ', $this->timeoutMilliseconds],
        };
        // SQLite names the PRAGMA result "timeout" as well.
        $previous = ($this->row($query) ?? throw new \UnexpectedValueException('The current database lock timeout is missing.'))->integer('timeout');
        if ($previous === $next) {
            return null;
        }

        $this->execute($setting . $next);

        return $setting . $previous;
    }

    private function transactionFailure(Throwable $error, bool $begun, bool $commitAttempted): Throwable
    {
        if ($commitAttempted) {
            return new IndeterminateOperationException('The queue transaction commit outcome is unknown.', $error);
        }
        if ($begun) {
            try {
                if (!$this->driver->rollbackTransaction()) {
                    throw new \RuntimeException('The database did not confirm rollback.');
                }
            } catch (Throwable $rollbackError) {
                return new IndeterminateOperationException(
                    'The queue transaction could not be confirmed rolled back.',
                    new RollbackFailure($error, $rollbackError),
                );
            }
        }

        if ($error instanceof TransportException || $error instanceof DeliveryLostException || $error instanceof MessageConflictException
            || $error instanceof FailureStateConflictException || $error instanceof FailureNotFoundException || $error instanceof UnsupportedFeatureException
            || $error instanceof \InvalidArgumentException) {
            return $error;
        }

        return new TransportException('The queue transaction was not applied.', OperationOutcome::NotApplied, $error);
    }

    private function validatePlatform(bool $installing = false): void
    {
        switch ($this->dialect) {
            case Dialect::Postgres:
                $row = $this->row("SELECT current_setting('server_version_num') AS version, current_setting('server_encoding') AS server_encoding,
                    current_setting('client_encoding') AS client_encoding, current_setting('block_size') AS block_size, current_schema() AS schema");
                if ($row === null || $row->integer('version') < 160000 || $row->integer('block_size') < 8192
                    || $row->string('server_encoding') !== 'UTF8' || $row->string('client_encoding') !== 'UTF8' || $row->nullableString('schema') === null) {
                    throw new UnsupportedFeatureException('PostgreSQL 16+, UTF8 server/client encodings, an 8 KiB+ block size and a configured schema are required.');
                }
                $this->schema ??= $row->string('schema');
                break;
            case Dialect::MySql:
                $this->validateMySql($installing);
                break;
            case Dialect::Sqlite:
                $row = $this->row('SELECT sqlite_version() AS version, (SELECT foreign_keys FROM pragma_foreign_keys) AS foreign_keys');
                if ($row === null || version_compare($row->string('version'), '3.37.0', '<') || $row->integer('foreign_keys') !== 1) {
                    throw new UnsupportedFeatureException('SQLite 3.37+ with foreign keys enabled is required.');
                }
                $this->schema ??= 'main';
                break;
        }
    }

    private static function supportsMySqlVersion(string $version): bool
    {
        return str_starts_with($version, '8.') && version_compare($version, '8.0.16', '>=');
    }

    private function validateMySql(bool $installing): void
    {
        $row = $this->row('SELECT VERSION() AS version, DATABASE() AS schema_name, @@SESSION.sql_mode AS sql_mode,
            @@SESSION.character_set_client AS client_charset, @@SESSION.character_set_connection AS connection_charset,
            @@SESSION.foreign_key_checks AS foreign_keys');
        if ($row === null || !self::supportsMySqlVersion($row->string('version'))
            || $row->nullableString('schema_name') === null || $row->integer('foreign_keys') !== 1
            || $row->string('client_charset') !== 'utf8mb4' || $row->string('connection_charset') !== 'utf8mb4'
            || array_intersect(['STRICT_TRANS_TABLES', 'STRICT_ALL_TABLES'], explode(',', $row->string('sql_mode'))) === []) {
            throw new UnsupportedFeatureException('MySQL 8.0.16+, a selected database, UTF8MB4, strict SQL mode and foreign keys are required.');
        }

        $this->schema ??= $row->string('schema_name');
        if (!$installing && !$this->mysqlTablesVerified) {
            $tables = $this->row("SELECT COUNT(*) AS engines FROM information_schema.tables
                WHERE table_schema = :schema AND table_name IN ('queue_messages', 'queue_failures') AND engine = 'InnoDB'", ['schema' => $this->schema]);
            if ($tables?->integer('engines') !== 2) {
                throw new UnsupportedFeatureException('Both MySQL queue tables must use InnoDB.');
            }
            $this->mysqlTablesVerified = true;
        }
    }
}
