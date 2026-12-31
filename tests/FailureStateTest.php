<?php

declare(strict_types=1);

use Componenta\Queue\Exception\TransportException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureQuery;
use Componenta\Queue\FailureReason;
use Componenta\Queue\FailureStatus;
use Componenta\Queue\OperationOutcome;

it('rejects redrive of inconsistent failure state without releasing the original publication', function (string $change, string $reason): void {
    $queue = $this->fixture->queue();
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    $failures = $queue->failures();
    $id = $failures->page(new FailureQuery(1))->items[0]->failureId;
    $table = $this->fixture->table('queue_failures');

    if ($change === 'exhaustion') {
        $this->fixture->execute('UPDATE ' . $this->fixture->table() . ' SET generation = ' . PHP_INT_MAX);
    }
    if ($change === 'failure') {
        $this->fixture->execute('UPDATE ' . $this->fixture->table() . " SET current_failure_id = 'another-failure'");
    } elseif ($change === 'queue') {
        $this->fixture->execute('UPDATE ' . $this->fixture->table() . " SET queue_name = 'unrelated'");
    } else {
        $update = match ($change) {
            'exhaustion' => 'generation = ' . PHP_INT_MAX,
            'generation' => 'generation = generation + 1',
            'body' => "raw_body = 'different'",
            'headers' => "raw_headers = '{}'",
        };
        $this->fixture->execute("UPDATE $table SET $update WHERE failure_id = :id", ['id' => $id]);
    }

    try {
        $failures->redrive($id);
        test()->fail('Redrive must preserve failed work when the stored state is inconsistent.');
    } catch (TransportException $error) {
        expect($error->outcome)->toBe(OperationOutcome::NotApplied)
            ->and($error->getMessage())->toContain($reason);
    }

    expect($failures->page(new FailureQuery(1))->items[0]->status)->toBe(FailureStatus::Pending)
        ->and($queue->receiver()->receive())->toBeNull();
})->with([
    'different body' => ['body', 'snapshot differs'],
    'different headers' => ['headers', 'snapshot differs'],
    'replaced current failure' => ['failure', 'does not own'],
    'stale generation' => ['generation', 'does not own'],
    'last generation' => ['exhaustion', 'counter is exhausted'],
    'ledger in another queue' => ['queue', 'lost its ledger'],
]);

it('reports an unreadable header map without losing the failure summary', function (): void {
    $queue = $this->fixture->queue();
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    $failures = $queue->failures();
    $before = $failures->page(new FailureQuery(1));
    $this->fixture->execute('UPDATE ' . $this->fixture->table('queue_failures') . " SET raw_headers = 'null'");

    expect(fn () => $failures->find($before->items[0]->failureId))
        ->toThrow(function (TransportException $error): void {
            expect($error->outcome)->toBe(OperationOutcome::NotApplied)
                ->and($error->getPrevious())->toBeInstanceOf(UnexpectedValueException::class);
        })
        ->and($failures->page(new FailureQuery(1)))->toEqual($before);
});

it('classifies a nonexistent failure consistently for both administrative actions', function (): void {
    $failures = $this->fixture->queue()->failures();
    $id = 'missing-failure';

    expect($failures->find($id))->toBeNull()
        ->and(fn () => $failures->redrive($id))->toThrow(\Componenta\Queue\Exception\FailureNotFoundException::class)
        ->and(fn () => $failures->discard($id))->toThrow(\Componenta\Queue\Exception\FailureNotFoundException::class);
});
