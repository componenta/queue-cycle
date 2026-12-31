<?php

declare(strict_types=1);

use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureQuery;
use Componenta\Queue\FailureReason;
use Componenta\Queue\FailureStatus;

it('counts a ledger due through both terminal and history retention only once', function (): void {
    $queue = $this->fixture->queue(['dedupRetentionMilliseconds' => 0, 'failureRetentionMilliseconds' => 0]);
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    $failureId = $queue->failures()->page(new FailureQuery(1))->items[0]->failureId;
    $queue->failures()->discard($failureId);

    $result = $queue->cleanup(3);

    expect($result->messagesDeleted)->toBe(1)
        ->and($result->failuresDeleted)->toBe(1)
        ->and($result->historiesDetached)->toBe(0)
        ->and($queue->failures()->find($failureId))->toBeNull();
    $repeat = $queue->cleanup(3);
    expect($repeat->messagesDeleted + $repeat->failuresDeleted + $repeat->historiesDetached)->toBe(0);
});

it('keeps due history and active work in a neighbouring queue outside cleanup', function (): void {
    $queues = [];
    $ids = [];
    foreach (['orders', 'Orders'] as $name) {
        $queue = $this->fixture->queue(['queue' => $name, 'dedupRetentionMilliseconds' => 0, 'failureRetentionMilliseconds' => 0]);
        $queues[] = $queue;
        $queue->publisher()->publish($this->fixture->message('same-logical-id'));
        $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
        $ids[] = $queue->failures()->page(new FailureQuery(1))->items[0]->failureId;
    }
    [$target, $other] = $queues;
    $target->failures()->discard($ids[0]);
    $other->failures()->redrive($ids[1]);
    $active = $other->receiver()->receive();

    $result = $target->cleanup(10);

    expect($result->messagesDeleted)->toBe(1)
        ->and($result->failuresDeleted)->toBe(1)
        ->and($result->historiesDetached)->toBe(0)
        ->and($other->failures()->find($ids[1])?->summary->status)->toBe(FailureStatus::Redriven);
    $active->acknowledge();
    $otherResult = $other->cleanup(10);
    expect($otherResult->messagesDeleted)->toBe(1)
        ->and($otherResult->failuresDeleted)->toBe(1);
});

it('keeps detached history until retention expires and charges each cleanup operation once', function (): void {
    $queue = $this->fixture->queue(['dedupRetentionMilliseconds' => 0, 'failureRetentionMilliseconds' => 60_000]);
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    $id = $queue->failures()->page(new FailureQuery(1))->items[0]->failureId;
    $queue->failures()->discard($id);

    expect(fn () => $queue->cleanup(0))->toThrow(InvalidArgumentException::class);
    $first = $queue->cleanup(2);
    expect($first->historiesDetached)->toBe(1)
        ->and($first->messagesDeleted)->toBe(1)
        ->and($first->failuresDeleted)->toBe(0)
        ->and($queue->failures()->find($id)?->summary->status)->toBe(FailureStatus::Discarded);

    $this->fixture->execute('UPDATE ' . $this->fixture->table('queue_failures')
        . ' SET retained_until = clock_timestamp() WHERE failure_id = :id', ['id' => $id]);
    $last = $queue->cleanup(1);
    expect($last->failuresDeleted)->toBe(1)
        ->and($queue->failures()->find($id))->toBeNull()
        ->and($queue->cleanup(1)->failuresDeleted)->toBe(0);
});

it('stops at the cleanup budget when multiple terminal records each have history', function (): void {
    $queue = $this->fixture->queue(['dedupRetentionMilliseconds' => 0, 'failureRetentionMilliseconds' => 0]);
    $failures = $queue->failures();
    foreach (['first', 'second'] as $id) {
        $queue->publisher()->publish($this->fixture->message($id));
        $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
        $failure = $failures->page(new FailureQuery(1, status: FailureStatus::Pending))->items[0];
        $failures->discard($failure->failureId);
    }

    $first = $queue->cleanup(2);
    expect($first->failuresDeleted)->toBe(1)
        ->and($first->messagesDeleted)->toBe(1)
        ->and($failures->page(new FailureQuery(2))->items)->toHaveCount(1);

    $next = $queue->cleanup(2);
    expect($next->failuresDeleted)->toBe(1)
        ->and($next->messagesDeleted)->toBe(1)
        ->and($failures->page(new FailureQuery(2))->items)->toBe([]);
});
