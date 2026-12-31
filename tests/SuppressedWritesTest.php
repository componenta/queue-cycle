<?php

declare(strict_types=1);

use Componenta\Queue\Cycle\Tests\Fixture;
use Componenta\Queue\Exception\IndeterminateOperationException;
use Componenta\Queue\Exception\TransportException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureQuery;
use Componenta\Queue\FailureReason;
use Componenta\Queue\FailureStatus;
use Componenta\Queue\OperationOutcome;
use Cycle\Database\DatabaseInterface;

/** A real PostgreSQL trigger can report zero affected rows without raising an SQL error. */
function suppressQueueWrite(Fixture $fixture, string $table, string $event): void
{
    $function = '"' . $fixture->schema . '"."suppress_queue_write"';
    $fixture->execute("CREATE FUNCTION $function() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END; $$");
    $fixture->execute("CREATE TRIGGER suppress_queue_write BEFORE $event ON $table FOR EACH ROW EXECUTE FUNCTION $function()");
}

function restoreQueueWrite(Fixture $fixture, string $table): void
{
    $fixture->execute("DROP TRIGGER suppress_queue_write ON $table");
}

function expectUnappliedWrite(Closure $operation): void
{
    $caught = null;
    try {
        $operation();
    } catch (TransportException $error) {
        $caught = $error;
    }
    expect($caught)->toBeInstanceOf(TransportException::class)
        ->and($caught->outcome)->toBe(OperationOutcome::NotApplied);
}

it('does not confirm ordinary or staged publication when its availability update is suppressed', function (bool $staged): void {
    $table = $this->fixture->table();
    $queue = $this->fixture->queue();
    suppressQueueWrite($this->fixture, $table, 'UPDATE');
    $message = $this->fixture->message();
    if ($staged) {
        $writer = $this->fixture->database->getDriver(DatabaseInterface::WRITE);
        $writer->beginTransaction();
        try {
            expect(fn () => $queue->transactionalPublisher()->stage($message, 1000))
                ->toThrow(IndeterminateOperationException::class);
            expect($writer->getTransactionLevel())->toBe(1);
        } finally {
            $writer->rollbackTransaction();
        }
    } else {
        expectUnappliedWrite(fn () => $queue->publisher()->publish($message, 1000));
    }
    expect((int) $this->fixture->row("SELECT count(*) AS count FROM $table")['count'])->toBe(0);
    restoreQueueWrite($this->fixture, $table);
    $queue->publisher()->publish($message);
    $queue->receiver()->receive()->acknowledge();
})->with([false, true]);

it('does not return idle when a selected reservation update is suppressed', function (): void {
    $table = $this->fixture->table();
    $queue = $this->fixture->queue();
    $queue->publisher()->publish($this->fixture->message());
    $receiver = $queue->receiver();
    suppressQueueWrite($this->fixture, $table, 'UPDATE');
    expectUnappliedWrite(fn () => $receiver->receive());
    expect($this->fixture->row("SELECT state, delivery_count FROM $table"))->toBe(['state' => 'ready', 'delivery_count' => 0]);

    restoreQueueWrite($this->fixture, $table);
    $delivery = $receiver->receive();
    expect($delivery->metadata()->deliveryCount)->toBe(1);
    $delivery->acknowledge();
});

it('preserves the original lease when a disposition or renewal is suppressed', function (string $operation, string $target, string $event): void {
    $table = $this->fixture->table();
    $queue = $this->fixture->queue(['leaseMilliseconds' => 60_000]);
    $queue->publisher()->publish($this->fixture->message());
    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    $before = $this->fixture->row("SELECT state, retry_count, lease_token, lease_until FROM $table");
    $affected = $this->fixture->table($target);
    suppressQueueWrite($this->fixture, $affected, $event);
    expectUnappliedWrite(match ($operation) {
        'ack' => $delivery->acknowledge(...),
        'retry' => fn () => $delivery->retry(0),
        'renew' => fn () => $delivery->lease()->renew(10_000),
        'fail' => fn () => $delivery->fail(new FailureDetails(FailureReason::Handler)),
    });
    expect($this->fixture->row("SELECT state, retry_count, lease_token, lease_until FROM $table"))->toBe($before)
        ->and($queue->failures()->page(new FailureQuery(10))->items)->toBeEmpty();
    restoreQueueWrite($this->fixture, $affected);
    $delivery->acknowledge();
    expect($receiver->receive())->toBeNull();
})->with([
    ['ack', 'queue_messages', 'UPDATE'],
    ['retry', 'queue_messages', 'UPDATE'],
    ['renew', 'queue_messages', 'UPDATE'],
    ['fail', 'queue_failures', 'INSERT'],
    ['fail', 'queue_messages', 'UPDATE'],
]);

it('rolls back both sides of administration when either update is suppressed', function (string $operation, string $target): void {
    $queue = $this->fixture->queue();
    $table = $this->fixture->table();
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    $id = $queue->failures()->page(new FailureQuery(1))->items[0]->failureId;
    $before = $this->fixture->row("SELECT state, generation, current_failure_id FROM $table");
    $affected = $this->fixture->table($target);
    suppressQueueWrite($this->fixture, $affected, 'UPDATE');
    expectUnappliedWrite(fn () => $queue->failures()->{$operation}($id));
    expect($this->fixture->row("SELECT state, generation, current_failure_id FROM $table"))->toBe($before)
        ->and($queue->failures()->find($id)->summary->status)->toBe(FailureStatus::Pending);
    restoreQueueWrite($this->fixture, $affected);
    $queue->failures()->{$operation}($id);
    expect($queue->failures()->find($id)->summary->status)->toBe($operation === 'redrive' ? FailureStatus::Redriven : FailureStatus::Discarded);
})->with(['redrive', 'discard'])->with(['queue_messages', 'queue_failures']);

it('does not count a suppressed cleanup deletion as successful', function (): void {
    $table = $this->fixture->table();
    $queue = $this->fixture->queue(['dedupRetentionMilliseconds' => 0]);
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->acknowledge();
    suppressQueueWrite($this->fixture, $table, 'DELETE');
    expectUnappliedWrite(fn () => $queue->cleanup(1));
    expect((int) $this->fixture->row("SELECT count(*) AS count FROM $table")['count'])->toBe(1);
    restoreQueueWrite($this->fixture, $table);
    expect($queue->cleanup(1)->messagesDeleted)->toBe(1);
});

it('bounds retries for a suppressed insert without confirming the publication', function (): void {
    $queue = $this->fixture->queue();
    $message = $this->fixture->message();
    $table = $this->fixture->table();
    suppressQueueWrite($this->fixture, $table, 'INSERT');
    try {
        expectUnappliedWrite(fn () => $queue->publisher()->publish($message));
        expect($queue->receiver()->receive())->toBeNull();
    } finally {
        restoreQueueWrite($this->fixture, $table);
    }

    $queue->publisher()->publish($message);
    $delivery = $queue->receiver()->receive();
    expect($delivery)->not->toBeNull()
        ->and($this->fixture->codec->decode($delivery->raw()))->toEqual($message);
    $delivery->acknowledge();
});

it('delivers one copy when transient publication conflicts clear during a retry', function (): void {
    $table = $this->fixture->table();
    // Model two successive conflicts whose competing rows disappear before the lookup.
    $this->fixture->execute('CREATE TEMP SEQUENCE publication_attempt');
    $this->fixture->execute(<<<'SQL'
        CREATE FUNCTION pg_temp.transient_conflict() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF nextval('pg_temp.publication_attempt') <= 2 THEN
                RETURN NULL;
            END IF;
            RETURN NEW;
        END;
        $$
        SQL);
    $this->fixture->execute("CREATE TRIGGER transient_conflict BEFORE INSERT ON $table
        FOR EACH ROW EXECUTE FUNCTION pg_temp.transient_conflict()");

    $queue = $this->fixture->queue();
    $message = $this->fixture->message();
    $queue->publisher()->publish($message);
    $queue->publisher()->publish($message);
    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull()
        ->and($this->fixture->codec->decode($delivery->raw()))->toEqual($message)
        ->and($delivery->metadata()->deliveryCount)->toBe(1);
    $delivery->acknowledge();
    expect($receiver->receive())->toBeNull();
});
