<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle\Internal;

use Componenta\Queue\Exception\UnsupportedFeatureException;

use function str_replace;

/** @internal */
enum Dialect: string
{
    case Postgres = 'Postgres';
    case MySql = 'MySQL';
    case Sqlite = 'SQLite';

    public static function forDriver(string $type): self
    {
        return self::tryFrom($type)
            ?? throw new UnsupportedFeatureException('Queue Cycle requires a PostgreSQL, MySQL or SQLite write driver.');
    }

    public function quote(string $identifier): string
    {
        $delimiter = $this === self::MySql ? '`' : '"';

        return $delimiter . str_replace($delimiter, $delimiter . $delimiter, $identifier) . $delimiter;
    }

    public function lockClause(bool $skipLocked = false, ?string $alias = null): string
    {
        if ($this === self::Sqlite) {
            return '';
        }

        return ' FOR UPDATE' . ($alias === null ? '' : ' OF ' . $alias) . ($skipLocked ? ' SKIP LOCKED' : '');
    }

    public function schemaFile(): string
    {
        return match ($this) {
            self::Postgres => 'schema.sql',
            self::MySql => 'schema.mysql.sql',
            self::Sqlite => 'schema.sqlite.sql',
        };
    }

    public function clockQuery(): string
    {
        return match ($this) {
            self::Postgres => "SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') AS instant",
            self::MySql => "SELECT DATE_FORMAT(UTC_TIMESTAMP(6), '%Y-%m-%d %H:%i:%s.%f') AS instant",
            self::Sqlite => "SELECT strftime('%Y-%m-%d %H:%M:%f', 'now') || '000' AS instant",
        };
    }
}
