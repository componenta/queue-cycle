<?php

declare(strict_types=1);

use Componenta\Queue\Cycle\Tests\Support\Process;
use Componenta\Queue\Exception\FailureStateConflictException;
use Componenta\Queue\Exception\MessageConflictException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureQuery;
use Componenta\Queue\FailureReason;
use Cycle\Database\DatabaseInterface;

it('arbitrates concurrent publications by full original content including delay', function (bool $conflict): void {
    $process = new Process($this->fixture);
    $queue = $this->fixture->queue();
    $writer = $this->fixture->database->getDriver(DatabaseInterface::WRITE);
    $writer->beginTransaction();
    $queue->transactionalPublisher()->stage($this->fixture->message());
    $process->send(['op' => 'publish', 'id' => 'message-1', 'delay' => $conflict ? 1 : 0]);
    $process->awaitLock($this->fixture);
    $writer->commitTransaction();

    $result = $process->read();
    if ($conflict) {
        expect($result['error'])->toBe(MessageConflictException::class);
    } else {
        expect($result)->toBe(['ok' => true]);
    }
    expect((int) $this->fixture->row('SELECT count(*) AS count FROM ' . $this->fixture->table())['count'])->toBe(1);
    $receiver = $queue->receiver();
    $receiver->receive()->acknowledge();
    expect($receiver->receive())->toBeNull();
})->with([false, true]);

it('serializes concurrent same-parameter redrive into one processing generation', function (): void {
    $queue = $this->fixture->queue();
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    $id = $queue->failures()->page(new FailureQuery(1))->items[0]->failureId;
    $first = new Process($this->fixture);
    $second = new Process($this->fixture);
    $writer = $this->fixture->database->getDriver(DatabaseInterface::WRITE);
    $writer->beginTransaction();
    $this->fixture->row('SELECT row_id FROM ' . $this->fixture->table() . ' FOR UPDATE');
    $first->send(['op' => 'redrive', 'id' => $id]);
    $second->send(['op' => 'redrive', 'id' => $id]);
    $first->awaitLock($this->fixture);
    $second->awaitLock($this->fixture);
    $writer->commitTransaction();
    expect($first->read())->toBe(['ok' => true])->and($second->read())->toBe(['ok' => true]);
    expect($this->fixture->row('SELECT generation, redrive_count, delivery_count FROM ' . $this->fixture->table()))
        ->toBe(['generation' => 2, 'redrive_count' => 1, 'delivery_count' => 0]);
    $receiver = $queue->receiver();
    $receiver->receive()->acknowledge();
    expect($receiver->receive())->toBeNull();
});

it('makes concurrent conflicting administration choose one durable outcome', function (string $secondOperation, int $secondDelay): void {
    $queue = $this->fixture->queue();
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    $id = $queue->failures()->page(new FailureQuery(1))->items[0]->failureId;
    $first = new Process($this->fixture);
    $second = new Process($this->fixture);
    $writer = $this->fixture->database->getDriver(DatabaseInterface::WRITE);
    $writer->beginTransaction();
    $this->fixture->row('SELECT row_id FROM ' . $this->fixture->table() . ' FOR UPDATE');
    $first->send(['op' => 'redrive', 'id' => $id, 'delay' => 0]);
    $second->send(['op' => $secondOperation, 'id' => $id, 'delay' => $secondDelay]);
    $first->awaitLock($this->fixture);
    $second->awaitLock($this->fixture);
    $writer->commitTransaction();
    $results = [$first->read(), $second->read()];
    expect(count(array_filter($results, static fn (array $result): bool => ($result['ok'] ?? false) === true)))->toBe(1);
    $errors = array_values(array_filter($results, static fn (array $result): bool => isset($result['error'])));
    expect($errors[0]['error'])->toBe(FailureStateConflictException::class);
    $row = $this->fixture->row('SELECT state, generation FROM ' . $this->fixture->table());
    expect($row['state'])->toBeIn(['ready', 'discarded'])
        ->and((int) $row['generation'])->toBe($row['state'] === 'ready' ? 2 : 1);
})->with([['redrive', 10], ['discard', 0]]);

it('skips a locked cleanup target while a concurrent duplicate publication retains its identity', function (): void {
    $queue = $this->fixture->queue(['dedupRetentionMilliseconds' => 0]);
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->acknowledge();
    $publish = new Process($this->fixture);
    $cleanup = new Process($this->fixture, ['dedupRetentionMilliseconds' => 0]);
    $writer = $this->fixture->database->getDriver(DatabaseInterface::WRITE);
    $writer->beginTransaction();
    $this->fixture->row('SELECT row_id FROM ' . $this->fixture->table() . ' FOR UPDATE');
    $publish->send(['op' => 'publish', 'id' => 'message-1']);
    $publish->awaitLock($this->fixture);
    expect($cleanup->request(['op' => 'cleanup']))->toBe(['messages' => 0, 'failures' => 0, 'detached' => 0]);
    $writer->commitTransaction();
    expect($publish->read())->toBe(['ok' => true]);
    expect($queue->receiver()->receive())->toBeNull();
    expect($queue->cleanup(10)->messagesDeleted)->toBe(1);
    $queue->publisher()->publish($this->fixture->message());
    expect($queue->receiver()->receive()->metadata()->deliveryCount)->toBe(1);
});

it('preserves pending failure identity while cleanup races a blocked redrive', function (): void {
    $queue = $this->fixture->queue(['dedupRetentionMilliseconds' => 0, 'failureRetentionMilliseconds' => 0]);
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    $id = $queue->failures()->page(new FailureQuery(1))->items[0]->failureId;
    $redrive = new Process($this->fixture);
    $cleanup = new Process($this->fixture, ['dedupRetentionMilliseconds' => 0, 'failureRetentionMilliseconds' => 0]);
    $writer = $this->fixture->database->getDriver(DatabaseInterface::WRITE);
    $writer->beginTransaction();
    $this->fixture->row('SELECT row_id FROM ' . $this->fixture->table() . ' FOR UPDATE');
    $redrive->send(['op' => 'redrive', 'id' => $id]);
    $redrive->awaitLock($this->fixture);
    expect($cleanup->request(['op' => 'cleanup']))->toBe(['messages' => 0, 'failures' => 0, 'detached' => 0]);
    $writer->commitTransaction();
    expect($redrive->read())->toBe(['ok' => true]);
    expect($queue->receiver()->receive()->metadata()->deliveryCount)->toBe(1);
});

it('documents live pagination when a smaller failure sequence commits after a later cursor', function (): void {
    $queue = $this->fixture->queue(['leaseMilliseconds' => 60_000]);
    $table = $this->fixture->table('queue_failures');
    $function = '"' . $this->fixture->schema . '"."pause_failure"';
    $this->fixture->execute("CREATE FUNCTION $function() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NEW.logical_id = 'slow' THEN
            PERFORM pg_advisory_xact_lock(hashtextextended(TG_TABLE_SCHEMA, 0));
        END IF;
        RETURN NEW;
    END; $$");
    $this->fixture->execute("CREATE TRIGGER pause_failure AFTER INSERT ON $table
        FOR EACH ROW EXECUTE FUNCTION $function()");

    $queue->publisher()->publish($this->fixture->message('slow'));
    $slow = new Process($this->fixture, ['leaseMilliseconds' => 60_000, 'ioTimeoutMilliseconds' => 10_000]);
    expect($slow->request(['op' => 'receive']))->toBe(['id' => 'slow', 'count' => 1]);
    $key = ['schema' => $this->fixture->schema];
    $this->fixture->row('SELECT pg_advisory_lock(hashtextextended(:schema, 0)) AS locked', $key);
    try {
        $slow->send(['op' => 'fail']);
        $slow->awaitLock($this->fixture);
        foreach (['fast-1', 'fast-2'] as $id) {
            $queue->publisher()->publish($this->fixture->message($id));
            $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
        }
        $first = $queue->failures()->page(new FailureQuery(1));
        expect($first->items[0]->messageId)->toBe('fast-1')->and($first->nextCursor)->not->toBeNull();
    } finally {
        $this->fixture->row('SELECT pg_advisory_unlock(hashtextextended(:schema, 0)) AS unlocked', $key);
    }
    expect($slow->read())->toBe(['ok' => true]);

    $continued = $queue->failures()->page(new FailureQuery(10, $first->nextCursor));
    $fresh = $queue->failures()->page(new FailureQuery(10));
    expect(array_map(static fn ($item) => $item->messageId, $continued->items))->toBe(['fast-2'])
        ->and($continued->nextCursor)->toBeNull()
        ->and(array_map(static fn ($item) => $item->messageId, $fresh->items))->toBe(['slow', 'fast-1', 'fast-2']);
});

it('drains mixed ready and expired work through independent concurrent consumers without duplicate ownership', function (): void {
    $queue = $this->fixture->queue(['leaseMilliseconds' => 60_000]);
    $expected = [];
    foreach (range(1, 12) as $index) {
        $id = 'expired-' . $index;
        $queue->publisher()->publish($this->fixture->message($id));
        $receiver = $queue->receiver();
        expect($receiver->receive()->metadata()->deliveryCount)->toBe(1);
        $receiver->close();
        $expected[$id] = 2;
    }
    $table = $this->fixture->table();
    $this->fixture->execute("UPDATE $table SET lease_until = clock_timestamp() - interval '1 second' WHERE state = 'leased'");
    foreach (range(1, 12) as $index) {
        $id = 'ready-' . $index;
        $queue->publisher()->publish($this->fixture->message($id));
        $expected[$id] = 1;
    }

    $processes = [];
    try {
        foreach (range(1, 4) as $index) {
            $processes[] = new Process($this->fixture, ['leaseMilliseconds' => 60_000]);
        }
        foreach ($processes as $process) {
            $process->send(['op' => 'drain', 'limit' => count($expected)]);
        }
        $observed = [];
        foreach ($processes as $process) {
            $result = $process->read(15);
            expect($result)->toHaveKey('completed');
            foreach ($result['completed'] as $entry) {
                expect(array_key_exists($entry['id'], $observed))->toBeFalse();
                $observed[$entry['id']] = $entry['deliveryCount'];
            }
        }
        ksort($expected);
        ksort($observed);
        expect($observed)->toBe($expected)
            ->and((int) $this->fixture->row("SELECT count(*) AS count FROM $table WHERE state = 'completed'")['count'])->toBe(count($expected))
            ->and($queue->failures()->page(new FailureQuery(10))->items)->toBeEmpty()
            ->and($queue->receiver()->receive())->toBeNull();
    } finally {
        foreach ($processes as $process) {
            $process->close();
        }
    }
});

it('continues a failure cursor across independent workers in both directions', function (): void {
    $queue = $this->fixture->queue();
    foreach (['first', 'second', 'third'] as $id) {
        $queue->publisher()->publish($this->fixture->message($id));
        $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    }

    $peer = new Process($this->fixture);
    $first = $peer->request(['op' => 'page']);
    expect($first['id'])->toBe('first')->and($first['next'])->toBeString();

    $second = $queue->failures()->page(new FailureQuery(1, $first['next']));
    expect($second->items)->toHaveCount(1)
        ->and($second->items[0]->messageId)->toBe('second')
        ->and($second->nextCursor)->toBeString();

    $last = $peer->request(['op' => 'page', 'cursor' => $second->nextCursor]);
    expect($last)->toBe(['id' => 'third', 'next' => null]);
});

it('leaves locked cleanup candidates for the next pass', function (bool $detached): void {
    $queue = $this->fixture->queue(['dedupRetentionMilliseconds' => 0]);
    $queue->publisher()->publish($this->fixture->message());
    $delivery = $queue->receiver()->receive();
    if ($detached) {
        $delivery->fail(new FailureDetails(FailureReason::Handler));
        $id = $queue->failures()->page(new FailureQuery(1))->items[0]->failureId;
        $queue->failures()->discard($id);
        expect($queue->cleanup(2)->historiesDetached)->toBe(1);
        $table = $this->fixture->table('queue_failures');
        $this->fixture->execute("UPDATE $table SET retained_until = clock_timestamp()");
    } else {
        $delivery->acknowledge();
        $table = $this->fixture->table();
    }

    $other = $this->fixture->queue(['ioTimeoutMilliseconds' => 500], database: $this->fixture->newDatabase());
    $writer = $this->fixture->database->getDriver(DatabaseInterface::WRITE);
    $writer->beginTransaction();
    try {
        $this->fixture->row("SELECT 1 FROM $table FOR UPDATE");
        $blocked = $other->cleanup(1);
        expect($blocked->messagesDeleted)->toBe(0)
            ->and($blocked->failuresDeleted)->toBe(0)
            ->and($blocked->historiesDetached)->toBe(0);
    } finally {
        $writer->rollbackTransaction();
    }

    $next = $other->cleanup(1);
    expect($next->messagesDeleted)->toBe($detached ? 0 : 1)
        ->and($next->failuresDeleted)->toBe($detached ? 1 : 0);
})->with(['terminal publication' => false, 'detached history' => true]);
