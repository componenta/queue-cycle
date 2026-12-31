<?php

declare(strict_types=1);

use Componenta\Queue\Exception\MessageConflictException;
use Componenta\Queue\Exception\FailureNotFoundException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureQuery;
use Componenta\Queue\FailureReason;
use Componenta\Queue\FailureStatus;

it('preserves binary payload and deduplicates an acknowledged logical publication', function (): void {
    $queue = $this->fixture->queue();
    $message = $this->fixture->message();
    $queue->publisher()->publish($message);
    $receiver = $queue->receiver();

    $delivery = $receiver->receive();
    expect($delivery)->not->toBeNull();
    expect($this->fixture->codec->decode($delivery->raw())->body)->toBe($message->body)
        ->and($delivery->metadata()->deliveryCount)->toBe(1)
        ->and($delivery->metadata()->retryCount)->toBe(0);
    $delivery->acknowledge();
    $queue->publisher()->publish($message);

    expect($receiver->receive())->toBeNull();
    expect(fn () => $queue->publisher()->publish($this->fixture->message(body: 'changed')))
        ->toThrow(MessageConflictException::class);
});

it('schedules retries without replacing the original bytes or original publication identity', function (): void {
    $queue = $this->fixture->queue();
    $queue->publisher()->publish($this->fixture->message());
    $receiver = $queue->receiver();
    $first = $receiver->receive();
    $raw = $first->raw();
    $first->retry(0);

    $second = $receiver->receive();
    expect($second->raw()->body)->toBe($raw->body)
        ->and($second->metadata()->retryCount)->toBe(1)
        ->and($second->metadata()->deliveryCount)->toBe(2);
    $second->acknowledge();
});

it('redrives a failed message once and preserves the resolved history', function (): void {
    $queue = $this->fixture->queue();
    $queue->publisher()->publish($this->fixture->message());
    $receiver = $queue->receiver();
    $delivery = $receiver->receive();
    $delivery->fail(new FailureDetails(FailureReason::Handler));
    $page = $queue->failures()->page(new FailureQuery(10));
    expect($page->items)->toHaveCount(1);
    $failureId = $page->items[0]->failureId;

    $queue->failures()->redrive($failureId);
    $queue->failures()->redrive($failureId);
    $history = $this->fixture->row(
        'SELECT generation, redrive_generation FROM ' . $this->fixture->table('queue_failures') . ' WHERE failure_id = :id',
        ['id' => $failureId],
    );
    expect($history)->toBe(['generation' => 1, 'redrive_generation' => 2])
        ->and($this->fixture->row('SELECT generation, redrive_count FROM ' . $this->fixture->table()))
        ->toBe(['generation' => 2, 'redrive_count' => 1]);

    $next = $receiver->receive();
    expect($next->metadata()->deliveryCount)->toBe(1)
        ->and($next->metadata()->retryCount)->toBe(0)
        ->and($queue->failures()->find($failureId)->summary->status)->toBe(FailureStatus::Redriven);
    $next->acknowledge();
    expect($receiver->receive())->toBeNull();
});

it('does not address an existing failure through a NUL-suffixed identifier', function (string $operation): void {
    $queue = $this->fixture->queue();
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    $store = $queue->failures();
    $id = $store->page(new FailureQuery(1))->items[0]->failureId;
    $differentId = $id . "\0different";

    if ($operation === 'find') {
        expect($store->find($differentId))->toBeNull();
    } else {
        expect(fn () => $store->{$operation}($differentId))->toThrow(FailureNotFoundException::class);
    }
    expect($store->find($id)->summary->status)->toBe(FailureStatus::Pending)
        ->and($queue->receiver()->receive())->toBeNull();
    if ($operation !== 'find') {
        $store->{$operation}($id);
        expect($store->find($id)->summary->status)->toBe($operation === 'redrive' ? FailureStatus::Redriven : FailureStatus::Discarded);
    }
})->with(['find', 'redrive', 'discard']);

it('preserves a large binary payload through lease renewal, retry, failure capture, redrive and acknowledgement', function (): void {
    $queue = $this->fixture->queue(['leaseMilliseconds' => 60_000]);
    $message = $this->fixture->message(body: random_bytes(512 * 1024));
    $queue->publisher()->publish($message);
    $receiver = $queue->receiver();

    $first = $receiver->receive();
    expect($this->fixture->codec->decode($first->raw())->body)->toBe($message->body);
    $first->lease()->renew(60_000);
    $first->retry(0);

    $second = $receiver->receive();
    expect($second->raw()->body)->toBe($first->raw()->body)
        ->and($second->metadata()->retryCount)->toBe(1);
    $second->fail(new FailureDetails(FailureReason::Handler));
    $store = $queue->failures();
    $id = $store->page(new FailureQuery(1))->items[0]->failureId;
    expect($store->find($id)->raw->body)->toBe($first->raw()->body);
    $store->redrive($id);

    $third = $receiver->receive();
    expect($third->raw()->body)->toBe($first->raw()->body)
        ->and($third->metadata()->retryCount)->toBe(0);
    $third->acknowledge();
    $queue->publisher()->publish($message);
    expect($receiver->receive())->toBeNull();
});

it('treats byte sequences that PostgreSQL text cannot represent as absent opaque failure identities', function (string $suffix): void {
    $queue = $this->fixture->queue();
    $queue->publisher()->publish($this->fixture->message());
    $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    $store = $queue->failures();
    $id = $store->page(new FailureQuery(1))->items[0]->failureId;
    $invalid = $id . $suffix;

    expect($store->find($invalid))->toBeNull()
        ->and(fn () => $store->redrive($invalid))->toThrow(FailureNotFoundException::class)
        ->and(fn () => $store->discard($invalid))->toThrow(FailureNotFoundException::class)
        ->and($store->find($id)->summary->status)->toBe(FailureStatus::Pending);
    $store->redrive($id);
    $queue->receiver()->receive()->acknowledge();
})->with([
    'invalid leading byte' => "\xff",
    'overlong sequence' => "\xc0\xaf",
    'encoded surrogate' => "\xed\xa0\x80",
    'NUL and invalid byte' => "\0\xff",
]);

it('supports the largest positive failure page limit without integer overflow', function (): void {
    $queue = $this->fixture->queue();
    foreach (['first', 'second', 'third'] as $id) {
        $queue->publisher()->publish($this->fixture->message($id));
        $queue->receiver()->receive()->fail(new FailureDetails(FailureReason::Handler));
    }
    $store = $queue->failures();
    $first = $store->page(new FailureQuery(1));
    expect($first->nextCursor)->not->toBeNull();
    $remaining = $store->page(new FailureQuery(PHP_INT_MAX, $first->nextCursor));
    expect(array_map(static fn ($item) => $item->messageId, $remaining->items))->toBe(['second', 'third'])
        ->and($remaining->nextCursor)->toBeNull()
        ->and($store->page(new FailureQuery(PHP_INT_MAX))->items)->toHaveCount(3);
});
