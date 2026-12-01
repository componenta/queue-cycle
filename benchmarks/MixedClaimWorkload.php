<?php

declare(strict_types=1);

/** Mixed ready/expired claims on an explicitly selected isolated database. */

use Componenta\Queue\Cycle\Tests\Fixture;
use Componenta\Queue\Cycle\Tests\Support\Process;
use Componenta\Queue\FailureQuery;

$dsn = getenv('QUEUE_BENCH_DSN');
if ($dsn === false || !str_starts_with($dsn, 'pgsql:') || preg_match('/(?:^|;)connect_timeout=[1-9][0-9]*(?:;|$)/', substr($dsn, 6)) !== 1) {
    throw new InvalidArgumentException('Set QUEUE_BENCH_DSN to an isolated PostgreSQL benchmark database with finite connect_timeout.');
}
putenv('QUEUE_TEST_DSN=' . $dsn);
foreach (['USER', 'PASSWORD'] as $name) {
    $value = getenv('QUEUE_BENCH_' . $name);
    putenv($value === false ? 'QUEUE_TEST_' . $name : 'QUEUE_TEST_' . $name . '=' . $value);
}
require dirname(__DIR__) . '/tests/bootstrap.php';

$options = getopt('', ['consumers:', 'messages:', 'payload-bytes:']);
$consumers = filter_var($options['consumers'] ?? '4', FILTER_VALIDATE_INT, ['options' => ['min_range' => 1, 'max_range' => 16]]);
$messages = filter_var($options['messages'] ?? '128', FILTER_VALIDATE_INT, ['options' => ['min_range' => 2, 'max_range' => 2_000]]);
$payloadBytes = filter_var($options['payload-bytes'] ?? '256', FILTER_VALIDATE_INT, ['options' => ['min_range' => 1, 'max_range' => 512 * 1024]]);
if ($consumers === false || $messages === false || $payloadBytes === false || $messages % 2 !== 0) {
    throw new InvalidArgumentException('Use 1..16 consumers, an even message count from 2..2000 and 1..524288 payload bytes.');
}

/** @param list<float> $samples @return array{p50:float,p95:float,p99:float} */
function mixedPercentiles(array $samples): array
{
    sort($samples, SORT_NUMERIC);
    $last = count($samples);
    return [
        'p50' => $samples[(int) ceil(0.50 * $last) - 1],
        'p95' => $samples[(int) ceil(0.95 * $last) - 1],
        'p99' => $samples[(int) ceil(0.99 * $last) - 1],
    ];
}

$fixture = new Fixture();
$processes = [];
try {
    $queue = $fixture->queue(['leaseMilliseconds' => 60_000]);
    $expected = [];
    // Non-compressible deterministic bytes keep payload-read costs visible.
    $body = '';
    for ($index = 0; strlen($body) < $payloadBytes; ++$index) {
        $body .= hash('sha256', 'queue-benchmark-' . $index, true);
    }
    $body = substr($body, 0, $payloadBytes);
    for ($index = 0; $index < intdiv($messages, 2); ++$index) {
        $id = 'expired-' . $index;
        $queue->publisher()->publish($fixture->message($id, $body));
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();
        if ($delivery === null || $fixture->codec->decode($delivery->raw())->id !== $id) {
            throw new RuntimeException('Failed to prepare an expired reservation.');
        }
        $receiver->close();
        $expected[$id] = 2;
    }
    $table = $fixture->table();
    $fixture->execute("UPDATE $table SET lease_until = clock_timestamp() - interval '1 second' WHERE state = 'leased'");
    for ($index = 0; $index < intdiv($messages, 2); ++$index) {
        $id = 'ready-' . $index;
        $queue->publisher()->publish($fixture->message($id, $body));
        $expected[$id] = 1;
    }
    for ($index = 0; $index < $consumers; ++$index) {
        $processes[] = new Process($fixture, ['leaseMilliseconds' => 60_000, 'ioTimeoutMilliseconds' => 5_000]);
    }

    $start = hrtime(true);
    foreach ($processes as $process) {
        $process->send(['op' => 'drain', 'limit' => $messages]);
    }
    $observed = $claims = $acks = $workerCounts = [];
    $emptyPolls = 0;
    $workerElapsed = 0.0;
    foreach ($processes as $process) {
        $result = $process->read(60);
        if (!isset($result['completed'])) {
            throw new RuntimeException('A benchmark consumer failed.');
        }
        $workerCounts[] = count($result['completed']);
        $emptyPolls += $result['emptyPolls'];
        $workerElapsed = max($workerElapsed, $result['elapsedMs']);
        foreach ($result['completed'] as $entry) {
            if (isset($observed[$entry['id']])) {
                throw new RuntimeException('Duplicate completed logical identity.');
            }
            $observed[$entry['id']] = $entry['deliveryCount'];
            $claims[] = $entry['claimMs'];
            $acks[] = $entry['ackMs'];
        }
    }
    $elapsed = (hrtime(true) - $start) / 1_000_000;
    ksort($expected);
    ksort($observed);
    if ($observed !== $expected
        || (int) $fixture->row("SELECT count(*) AS count FROM $table WHERE state = 'completed'")['count'] !== $messages
        || $queue->failures()->page(new FailureQuery(10))->items !== []) {
        throw new RuntimeException('Mixed workload did not complete exactly the expected message generations.');
    }
    $environment = $fixture->row("SELECT current_setting('server_version') AS postgres, current_setting('fsync') AS fsync, current_setting('synchronous_commit') AS synchronous_commit");
    $output = [
        'php' => PHP_VERSION,
        'database' => $environment,
        'consumers' => $consumers,
        'messages' => $messages,
        'payloadBytes' => $payloadBytes,
        'completedPerConsumer' => $workerCounts,
        'emptyPolls' => $emptyPolls,
        'elapsedMsIncludingIdleDrain' => $elapsed,
        'longestWorkerMsIncludingIdleDrain' => $workerElapsed,
        'claimMs' => mixedPercentiles($claims),
        'ackMs' => mixedPercentiles($acks),
        'generationInvariantVerified' => true,
    ];
} finally {
    foreach ($processes as $process) {
        $process->close();
    }
    $fixture->close();
}
echo json_encode($output, JSON_THROW_ON_ERROR | JSON_PRETTY_PRINT) . PHP_EOL;
