<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle;

use Componenta\Queue\Cycle\Internal\Connection;
use Componenta\Queue\Cycle\Internal\Dialect;
use Cycle\Database\DatabaseInterface;

use function dirname;
use function strtr;
use function trim;

final class Schema
{
    public static function install(DatabaseInterface $database): void
    {
        $connection = new Connection($database, 5_000);
        $sql = file_get_contents(dirname(__DIR__) . '/resources/' . $connection->dialect->schemaFile());
        if ($sql === false) {
            throw new \RuntimeException('The packaged queue schema could not be read.');
        }

        $connection->install(static function () use ($connection, $sql): void {
            $marker = Connection::INSTALLATION_MARKER_PREFIX . bin2hex(random_bytes(16));
            $replacements = [
                '{{ledger}}' => $connection->table('queue_messages'),
                '{{failures}}' => $connection->table('queue_failures'),
                '{{marker}}' => $marker,
            ];
            // Split the bundled template before identifiers can introduce quoted semicolons.
            foreach (explode(';', $sql) as $statement) {
                if (trim($statement) !== '') {
                    $connection->execute(strtr($statement, $replacements));
                }
            }

            if ($connection->dialect === Dialect::Postgres) {
                $connection->execute('COMMENT ON TABLE ' . $connection->table('queue_failures') . " IS '$marker'");
            }
        });
    }
}
