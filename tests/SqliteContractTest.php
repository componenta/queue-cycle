<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle\Tests;

use Componenta\Queue\Cycle\QueueConfig;
use Componenta\Queue\Cycle\Schema;
use Componenta\Queue\Cycle\SqliteQueue;
use Componenta\Queue\MessageCodecInterface;
use Cycle\Database\Config\SQLiteDriverConfig;
use Cycle\Database\Database;
use Cycle\Database\Driver\SQLite\SQLiteDriver;

final class SqliteContractTest extends NativeSqlQueueContract
{
    protected function setUp(): void
    {
        $driver = SQLiteDriver::create(new SQLiteDriverConfig());
        $this->database = new Database('queue', '', $driver);
        $this->database->execute('PRAGMA foreign_keys = ON');
        Schema::install($this->database);
    }

    protected function newQueue(QueueConfig $config, MessageCodecInterface $codec): SqliteQueue
    {
        return new SqliteQueue($this->database, $config, $codec);
    }
}
