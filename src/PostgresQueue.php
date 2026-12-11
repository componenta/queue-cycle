<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle;

use Componenta\Queue\Cycle\Internal\Dialect;
use Componenta\Queue\Cycle\Internal\QueueOperations;
use Componenta\Queue\MessageCodecInterface;
use Cycle\Database\DatabaseInterface;

final readonly class PostgresQueue
{
    use QueueOperations;

    public function __construct(DatabaseInterface $database, QueueConfig $config, MessageCodecInterface $codec)
    {
        $this->store = self::createStore($database, $config, Dialect::Postgres);
        $this->codec = $codec;
    }
}
