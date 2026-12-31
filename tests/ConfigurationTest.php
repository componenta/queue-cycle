<?php

declare(strict_types=1);

use Componenta\Clock\ManualMonotonicClock;
use Componenta\Clock\MonotonicClockInterface;
use Componenta\Clock\SleeperInterface;
use Componenta\Queue\Cycle\PostgresQueue;
use Componenta\Queue\Cycle\QueueConfig;
use Componenta\Queue\Cycle\Internal\Connection;
use Componenta\Queue\Cycle\Schema;
use Componenta\Queue\Cycle\Tests\Fixture;
use Componenta\Queue\Exception\InvalidMessageException;
use Componenta\Queue\Exception\MessageConflictException;
use Componenta\Queue\Exception\UnsupportedFeatureException;
use Componenta\Queue\Headers;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureQuery;
use Componenta\Queue\FailureReason;
use Componenta\Queue\FailureStatus;
use Componenta\Queue\Message;
use Componenta\Queue\MessageCodecInterface;
use Componenta\Queue\RawMessage;
use Cycle\Database\Config\Postgres\DsnConnectionConfig;
use Cycle\Database\Config\PostgresDriverConfig;
use Cycle\Database\Database;
use Cycle\Database\DatabaseInterface;
use Cycle\Database\Driver\Postgres\PostgresDriver;

it('uses only the authoritative write driver when the configured read replica is empty', function (): void {
    $replica = new Fixture();
    try {
        $database = new Database('split', '', $this->fixture->database->getDriver(DatabaseInterface::WRITE), $replica->database->getDriver(DatabaseInterface::WRITE));
        $queue = $this->fixture->queue(database: $database);
        $queue->publisher()->publish($this->fixture->message());
        $delivery = $queue->receiver()->receive();
        expect($delivery)->not->toBeNull();
        $delivery->acknowledge();
        expect((int) $replica->row('SELECT count(*) AS count FROM ' . $replica->table())['count'])->toBe(0);
        expect($queue->receiver()->receive())->toBeNull();
    } finally {
        $replica->close();
    }
});

it('does not close the borrowed connection when a receiver closes', function (): void {
    $queue = $this->fixture->queue();
    $pid = (int) $this->fixture->row('SELECT pg_backend_pid() AS pid')['pid'];
    $queue->publisher()->publish($this->fixture->message());
    $receiver = $queue->receiver();
    $receiver->receive();
    $receiver->close();
    expect((int) $this->fixture->row('SELECT pg_backend_pid() AS pid')['pid'])->toBe($pid);
    expect($this->fixture->row('SELECT state FROM ' . $this->fixture->table())['state'])->toBe('leased');
});

it('rejects non-UTF8 connection configuration before consuming and works after correction', function (): void {
    $queue = $this->fixture->queue();
    $queue->publisher()->publish($this->fixture->message());
    $this->fixture->execute("SET client_encoding = 'LATIN1'");
    expect(fn () => $queue->receiver()->receive())->toThrow(UnsupportedFeatureException::class);
    $this->fixture->execute("SET client_encoding = 'UTF8'");
    expect($queue->receiver()->receive()->metadata()->deliveryCount)->toBe(1);
});

it('uses read committed for owned transactions and preserves the caller isolation', function (): void {
    $this->fixture->execute('SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ');
    $connection = new Connection($this->fixture->database, 2_000);
    $isolation = fn (): mixed => $this->fixture->row("SELECT current_setting('transaction_isolation') AS isolation")['isolation'];

    expect($isolation())->toBe('repeatable read');
    expect($connection->transaction($isolation))->toBe('read committed');
    expect($isolation())->toBe('repeatable read');

    $writer = $this->fixture->database->getDriver(DatabaseInterface::WRITE);
    $writer->beginTransaction();
    try {
        $this->fixture->queue()->transactionalPublisher()->stage($this->fixture->message('staged', 'ordinary body'));
        expect($isolation())->toBe('repeatable read');
    } finally {
        $writer->rollbackTransaction();
    }
    expect((int) $this->fixture->row('SELECT count(*) AS count FROM ' . $this->fixture->table())['count'])->toBe(0);
});

it('reads timestamps independently of session DateStyle without changing the borrowed session', function (): void {
    $queue = $this->fixture->queue();
    $this->fixture->execute("SET DateStyle TO 'SQL, DMY'");
    $queue->publisher()->publish($this->fixture->message());
    // A fixed past availability makes an ambiguous/non-ISO date visible on every test day.
    $this->fixture->execute('UPDATE ' . $this->fixture->table() . " SET available_at = '2000-01-13 12:34:56.123456+00'::timestamptz");
    $receiver = $queue->receiver();

    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull();
    $stored = $this->fixture->row('SELECT to_char(received_at AT TIME ZONE \'UTC\', \'YYYY-MM-DD HH24:MI:SS.US\') AS received FROM ' . $this->fixture->table());
    expect($delivery->metadata()->receivedAt->setTimezone(new DateTimeZone('UTC'))->format('Y-m-d H:i:s.u'))->toBe($stored['received']);
    expect($delivery->lease()->renew(5_000)->expiresAt)->toBeGreaterThan($delivery->metadata()->receivedAt);
    $delivery->acknowledge();
    expect($this->fixture->row("SELECT current_setting('DateStyle') AS style")['style'])->toBe('SQL, DMY');
    expect(fn () => $queue->publisher()->publish($this->fixture->message(body: 'conflicting original')))
        ->toThrow(MessageConflictException::class);
    expect($this->fixture->row("SELECT current_setting('DateStyle') AS style")['style'])->toBe('SQL, DMY');

    $writer = $this->fixture->database->getDriver(DatabaseInterface::WRITE);
    $writer->beginTransaction();
    $queue->transactionalPublisher()->stage($this->fixture->message('staged'));
    expect($this->fixture->row("SELECT current_setting('DateStyle') AS style")['style'])->toBe('SQL, DMY');
    $writer->rollbackTransaction();
    expect($receiver->receive())->toBeNull();
});

it('rejects a readonly driver before acquiring anything', function (): void {
    $readonly = PostgresDriver::create(new PostgresDriverConfig(
        connection: new DsnConnectionConfig(dsn: (string) getenv('QUEUE_TEST_DSN'), user: (string) (getenv('QUEUE_TEST_USER') ?: 'queue_test')),
        schema: $this->fixture->schema,
        readonly: true,
        reconnect: false,
    ));
    expect(fn () => $this->fixture->queue(database: new Database('readonly', '', $readonly)))->toThrow(UnsupportedFeatureException::class);
    $queue = $this->fixture->queue();
    $queue->publisher()->publish($this->fixture->message());
    expect($queue->receiver()->receive())->not->toBeNull();
});

it('enforces queue and logical identity byte limits without normalizing Unicode or case', function (): void {
    expect(fn () => $this->fixture->queue(['queue' => str_repeat('é', 65)]))->toThrow(InvalidArgumentException::class);
    $queue = $this->fixture->queue(['queue' => str_repeat('é', 64)]);
    expect(fn () => $queue->publisher()->publish($this->fixture->message(str_repeat('é', 128))))->toThrow(InvalidMessageException::class);
    foreach (['A', 'a', 'é', "e\u{0301}", str_repeat('é', 127) . 'a'] as $id) {
        $queue->publisher()->publish($this->fixture->message($id));
    }
    $receiver = $queue->receiver();
    $ids = [];
    while (($delivery = $receiver->receive()) !== null) {
        $ids[] = $this->fixture->codec->decode($delivery->raw())->id;
        $delivery->acknowledge();
    }
    expect($ids)->toHaveCount(5)->and(count(array_unique($ids)))->toBe(5);
});

it('compares original header values while ignoring their insertion order', function (): void {
    $queue = $this->fixture->queue();
    $base = $this->fixture->message();
    $first = new Message($base->id, $base->type, $base->body, new Headers(['a' => 'one', 'b' => 'two']));
    $reordered = new Message($base->id, $base->type, $base->body, new Headers(['b' => 'two', 'a' => 'one']));
    $different = new Message($base->id, $base->type, $base->body, new Headers(['a' => 'one', 'b' => 'changed']));
    $queue->publisher()->publish($first);
    $queue->publisher()->publish($reordered);
    expect(fn () => $queue->publisher()->publish($different))->toThrow(MessageConflictException::class);
    expect((int) $this->fixture->row('SELECT count(*) AS count FROM ' . $this->fixture->table())['count'])->toBe(1);
});

it('rejects unsupported durations before any database change', function (): void {
    $queue = $this->fixture->queue();
    expect(fn () => $queue->publisher()->publish($this->fixture->message(), QueueConfig::MAX_DURATION_MILLISECONDS + 1))->toThrow(UnsupportedFeatureException::class);
    expect((int) $this->fixture->row('SELECT count(*) AS count FROM ' . $this->fixture->table())['count'])->toBe(0);
    $queue->publisher()->publish($this->fixture->message(), 25);
    $receiver = $queue->receiver();
    $available = new DateTimeImmutable($this->fixture->row('SELECT available_at FROM ' . $this->fixture->table())['available_at']);
    $delivery = $receiver->receive(1_000);
    expect($delivery)->not->toBeNull()->and($delivery->metadata()->receivedAt)->toBeGreaterThanOrEqual($available);
});

it('binds cursors to one installation and preserves them across ordinary new connections', function (): void {
    $queue = $this->fixture->queue();
    foreach (['old-1', 'old-2'] as $id) {
        $queue->publisher()->publish($this->fixture->message($id));
        $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    }
    $same = $this->fixture->queue(database: $this->fixture->newDatabase());
    // An omitted status filter is valid on every page, including the continuation.
    set_error_handler(static function (int $severity, string $message, string $file, int $line): never {
        throw new ErrorException($message, 0, $severity, $file, $line);
    }, E_WARNING);
    try {
        $cursor = $queue->failures()->page(new FailureQuery(1))->nextCursor;
        $continued = $same->failures()->page(new FailureQuery(1, $cursor));
    } finally {
        restore_error_handler();
    }
    expect($cursor)->not->toBeNull()
        ->and($continued->items[0]->messageId)->toBe('old-2');

    $this->fixture->execute('DROP TABLE ' . $this->fixture->table('queue_failures'));
    $this->fixture->execute('DROP TABLE ' . $this->fixture->table());
    Schema::install($this->fixture->database);
    foreach (['replacement-1', 'replacement-2'] as $id) {
        $queue->publisher()->publish($this->fixture->message($id));
        $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    }
    expect(fn () => $queue->failures()->page(new FailureQuery(1, $cursor)))->toThrow(InvalidArgumentException::class);
    expect($queue->failures()->page(new FailureQuery(1))->items[0]->messageId)->toBe('replacement-1');
});

it('does not begin a new database poll after the receive wait deadline', function (int $wakeNanoseconds, bool $acquired): void {
    $queue = $this->fixture->queue(['pollIntervalMilliseconds' => 3]);
    $clock = new ManualMonotonicClock();
    $sleeps = [];
    $sleeper = $this->createStub(SleeperInterface::class);
    $sleeper->method('sleepMicroseconds')->willReturnCallback(
        function (int $microseconds) use ($queue, $clock, &$sleeps, $wakeNanoseconds): void {
            $sleeps[] = $microseconds;
            $clock->advance($wakeNanoseconds);
            $queue->publisher()->publish($this->fixture->message());
        },
    );
    $receiver = $queue->receiver(clock: $clock, sleeper: $sleeper);

    $delivery = $receiver->receive(10);
    expect($sleeps)->toBe([3_000]);
    if ($acquired) {
        expect($delivery)->not->toBeNull();
    } else {
        expect($delivery)->toBeNull();
        $delivery = $receiver->receive(0);
        expect($delivery)->not->toBeNull()->and($sleeps)->toBe([3_000]);
    }
    expect($delivery->metadata()->deliveryCount)->toBe(1);
    $delivery->acknowledge();
    expect($receiver->receive())->toBeNull();
})->with([
    'interrupted pause' => [1_000_000, true],
    'regular pause' => [3_000_000, true],
    'exact deadline' => [10_000_000, false],
    'late wake-up' => [20_000_000, false],
]);

it('bounds SQL receiver pauses by the remaining wait and sleep limits', function (
    int $waitMilliseconds,
    int $elapsedNanoseconds,
    int $pollMilliseconds,
    array $expectedSleeps,
): void {
    $queue = $this->fixture->queue(['pollIntervalMilliseconds' => $pollMilliseconds]);
    $now = 0;
    $clock = $this->createStub(MonotonicClockInterface::class);
    $clock->method('nowNanoseconds')->willReturnCallback(
        static function () use (&$now, $elapsedNanoseconds): int {
            $sample = $now;
            // Database time advances even if no sleep is requested.
            $now += $elapsedNanoseconds;
            return $sample;
        },
    );
    $sleeps = [];
    $sleeper = $this->createStub(SleeperInterface::class);
    $sleeper->method('sleepMicroseconds')->willReturnCallback(
        static function (int $microseconds) use (&$now, &$sleeps, $waitMilliseconds): void {
            $sleeps[] = $microseconds;
            $now = max($now, $waitMilliseconds * 1_000_000);
        },
    );
    $receiver = $queue->receiver(clock: $clock, sleeper: $sleeper);

    expect($receiver->receive($waitMilliseconds))->toBeNull()
        ->and($sleeps)->toBe($expectedSleeps);
})->with([
    'remaining nanoseconds round down' => [2, 999_001, 10, [1_000]],
    'a positive sub-microsecond remainder waits at least once' => [1, 999_999, 10, [1]],
    'a single pause never exceeds a second' => [2_000, 1_000_000, 1_800, [1_000_000]],
    'database poll consumes the remaining wait' => [1, 1_000_000, 10, []],
]);

it('rejects invalid queue names and unsupported I/O and work limits', function (array $settings): void {
    expect(fn () => $this->fixture->queue($settings))->toThrow(InvalidArgumentException::class);
})->with([
    'empty name' => [['queue' => '']],
    'invalid encoding' => [['queue' => "jobs\xff"]],
    'control character' => [['queue' => "a\nb"]],
    'one byte too many' => [['queue' => str_repeat('é', 64) . 'a']],
    'lease must be positive' => [['leaseMilliseconds' => 0]],
    'poll interval must be positive' => [['pollIntervalMilliseconds' => 0]],
    'negative deduplication retention' => [['dedupRetentionMilliseconds' => -1]],
    'negative failure retention' => [['failureRetentionMilliseconds' => -1]],
    'no deliveries' => [['maxDeliveries' => 0]],
    'no maintenance' => [['maintenanceLimit' => 0]],
    'no timeout' => [['ioTimeoutMilliseconds' => 0]],
    'oversized timeout' => [['ioTimeoutMilliseconds' => 2_147_483_648]],
]);

it('rejects invalid failure cursors without disturbing the current failure page', function (): void {
    $queue = $this->fixture->queue();
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    $store = $queue->failures();
    $before = $store->page(new FailureQuery(1));

    foreach (['bad!', str_repeat('a', 1025), 'A', 'ew'] as $cursor) {
        expect(fn () => $store->page(new FailureQuery(1, cursor: $cursor)))->toThrow(InvalidArgumentException::class);
    }
    expect($store->page(new FailureQuery(1)))->toEqual($before);
});

it('refuses to issue a failure cursor for a missing installation identity', function (): void {
    $queue = $this->fixture->queue();
    foreach (['one', 'two'] as $id) {
        $queue->publisher()->publish($this->fixture->message($id));
        $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    }
    $this->fixture->execute('COMMENT ON TABLE ' . $this->fixture->table('queue_failures') . ' IS NULL');

    expect(fn () => $queue->failures()->page(new FailureQuery(1)))
        ->toThrow(UnsupportedFeatureException::class, 'installation identity')
        ->and($queue->failures()->page(new FailureQuery(2))->items)->toHaveCount(2);
});

it('accepts the exact duration and work limits and rejects a millisecond beyond the range', function (): void {
    $maximum = 9_007_199_254_740;
    $config = new QueueConfig('jobs', $maximum, 1, 0, null, 2_147_483_647, 1, 1);
    expect($config->leaseMilliseconds)->toBe($maximum)
        ->and($config->dedupRetentionMilliseconds)->toBe(0)
        ->and($config->failureRetentionMilliseconds)->toBeNull();

    $short = new QueueConfig('jobs', 1, 1, null, $maximum, 1, 1, 1);
    expect($short->failureRetentionMilliseconds)->toBe($maximum)
        ->and(fn () => new QueueConfig('jobs', 1, 1, $maximum + 1, null, 1, 1, 1))
        ->toThrow(UnsupportedFeatureException::class);
});

it('rejects invalid delays before encoding messages or joining the caller transaction', function (): void {
    $codec = $this->createMock(MessageCodecInterface::class);
    $codec->expects($this->never())->method('encode');
    $queue = new PostgresQueue(
        $this->fixture->database,
        new QueueConfig('jobs', 5_000, 3, 0, 0, 1_000, 5, 1),
        $codec,
    );
    $message = $this->fixture->message();
    expect(fn () => $queue->publisher()->publish($message, -1))->toThrow(InvalidArgumentException::class);

    $writer = $this->fixture->database->getDriver(DatabaseInterface::WRITE);
    $writer->beginTransaction();
    try {
        expect(fn () => $queue->transactionalPublisher()->stage($message, -1))->toThrow(InvalidArgumentException::class)
            ->and($writer->getTransactionLevel())->toBe(1);
    } finally {
        $writer->rollbackTransaction();
    }
});

it('leaves work available to its current owner after invalid timing requests', function (): void {
    $queue = $this->fixture->queue();
    $message = $this->fixture->message();
    $queue->publisher()->publish($message);
    $receiver = $queue->receiver();
    expect(fn () => $receiver->receive(-1))->toThrow(InvalidArgumentException::class)
        ->and(fn () => $receiver->receive(QueueConfig::MAX_DURATION_MILLISECONDS + 1))
        ->toThrow(UnsupportedFeatureException::class);

    $delivery = $receiver->receive();
    expect($delivery->metadata()->deliveryCount)->toBe(1)
        ->and(fn () => $delivery->lease()->renew(0))->toThrow(InvalidArgumentException::class)
        ->and(fn () => $delivery->retry(-1))->toThrow(InvalidArgumentException::class);
    $delivery->fail(new FailureDetails(FailureReason::Handler));

    $failures = $queue->failures();
    $id = $failures->page(new FailureQuery(1))->items[0]->failureId;
    expect(fn () => $failures->redrive($id, -1))->toThrow(InvalidArgumentException::class)
        ->and($failures->find($id)->summary->status)->toBe(FailureStatus::Pending)
        ->and($receiver->receive())->toBeNull();

    $failures->redrive($id, 0);
    $next = $receiver->receive();
    expect($this->fixture->codec->decode($next->raw()))->toEqual($message);
    $next->acknowledge();
});

it('retains a canonical raw header map across repeated publications from a custom codec', function (
    array $values,
    string $stored,
): void {
    $codec = $this->createStub(MessageCodecInterface::class);
    $codec->method('encode')->willReturnCallback(
        static fn (Message $message): RawMessage => new RawMessage($message->body, $message->headers),
    );
    $queue = new PostgresQueue(
        $this->fixture->database,
        new QueueConfig('jobs', 5_000, 3, 0, 0, 1_000, 5, 1),
        $codec,
    );
    $base = $this->fixture->message();
    $publish = fn (array $headers) => $queue->publisher()->publish(
        new Message($base->id, $base->type, $base->body, new Headers($headers)),
    );
    $publish($values);
    $publish(array_reverse($values));
    $row = $this->fixture->row("SELECT convert_from(raw_headers, 'UTF8') AS headers FROM " . $this->fixture->table());
    expect($row['headers'])->toBe($stored)
        ->and(fn () => $publish(['path' => 'changed'] + $values))->toThrow(MessageConflictException::class);

    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    expect($delivery->raw()->headers->values)->toEqual($values);
    $delivery->acknowledge();
    expect($receiver->receive())->toBeNull();
})->with([
    'empty map' => [[], '{}'],
    'unicode and path separators' => [['path' => 'été/1', 'a' => '2'], '{"a":"2","path":"été/1"}'],
]);
