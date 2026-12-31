<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle\Tests;

use Componenta\Clock\MonotonicClockInterface;
use Componenta\Clock\SleeperInterface;
use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\Cycle\MySqlQueue;
use Componenta\Queue\Cycle\QueueConfig;
use Componenta\Queue\Cycle\SqliteQueue;
use Componenta\Queue\Exception\DeliveryLostException;
use Componenta\Queue\FailureDetails;
use Componenta\Queue\FailureQuery;
use Componenta\Queue\FailureReason;
use Componenta\Queue\Message;
use Componenta\Queue\MessageCodecInterface;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;
use Componenta\Queue\ReceiverInterface;
use Componenta\Queue\Tests\Support\PortableQueueContract;
use Componenta\Queue\Tests\Support\QueueHarness;
use Cycle\Database\DatabaseInterface;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

abstract class NativeSqlQueueContract extends TestCase
{
    use PortableQueueContract;

    protected DatabaseInterface $database;

    abstract protected function newQueue(QueueConfig $config, MessageCodecInterface $codec): MySqlQueue | SqliteQueue;

    protected function contractQueue(string $name = 'jobs', ?MessageCodecInterface $codec = null): QueueHarness
    {
        $codec ??= $this->wire();
        $queue = $this->newQueue($this->config($name), $codec);

        return new QueueHarness($queue->publisher(), $queue->receiver(...), $queue->failures(), $codec);
    }

    public function testRequiresForeignKeysAndLeavesTheConnectionUsableAfterCorrection(): void
    {
        $queue = $this->newQueue($this->config('jobs'), $this->wire());
        $setting = $queue instanceof SqliteQueue ? 'PRAGMA foreign_keys' : 'SET SESSION foreign_key_checks';
        $this->database->execute($setting . ' = 0');
        try {
            $queue->receiver()->receive();
            self::fail('A queue requires foreign key enforcement.');
        } catch (\Componenta\Queue\Exception\UnsupportedFeatureException $error) {
            self::assertStringContainsString('foreign keys', $error->getMessage());
        } finally {
            $this->database->execute($setting . ' = 1');
        }
        self::assertNull($queue->receiver()->receive());
    }

    public function testZeroWaitPollsWithoutReadingTheClockOrSleeping(): void
    {
        $queue = $this->newQueue($this->config('nonblocking'), $this->wire());
        $clock = $this->createMock(MonotonicClockInterface::class);
        $clock->expects(self::never())->method('nowNanoseconds');
        $sleeper = $this->createMock(SleeperInterface::class);
        $sleeper->expects(self::never())->method('sleepMicroseconds');
        $receiver = $queue->receiver(clock: $clock, sleeper: $sleeper);

        self::assertNull($receiver->receive(0));
        $message = new Message('available', new MessageType('test.poll', 1), 'ready');
        $queue->publisher()->publish($message);
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        self::assertEquals($message, $this->wire()->decode($delivery->raw()));
        $delivery->acknowledge();
        $receiver->close();
    }

    public function testStagedPublicationFollowsTheBusinessTransaction(): void
    {
        $queue = $this->newQueue($this->config('staged'), $this->wire());
        $message = new Message('staged-once', new MessageType('test.stage', 1), "data\0");
        $driver = $this->database->getDriver(DatabaseInterface::WRITE);
        $receiver = $queue->receiver();

        self::assertTrue($driver->beginTransaction());
        $queue->transactionalPublisher()->stage($message);
        self::assertTrue($driver->rollbackTransaction());
        self::assertNull($receiver->receive());

        self::assertTrue($driver->beginTransaction());
        $queue->transactionalPublisher()->stage($message);
        self::assertTrue($driver->commitTransaction());
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        self::assertEquals($message, $this->wire()->decode($delivery->raw()));
        $delivery->acknowledge();
        $receiver->close();
    }

    public function testAnElapsedDatabaseLeaseCannotSettleReclaimedWork(): void
    {
        $queue = $this->newQueue($this->config('recovery', 200), $this->wire());
        $message = new Message('recovered-once', new MessageType('test.recover', 1), 'recoverable');
        $queue->publisher()->publish($message);
        $first = $queue->receiver();
        $second = $queue->receiver();
        $stale = $first->receive();
        self::assertNotNull($stale);

        $current = $second->receive(5_000);
        self::assertNotNull($current);
        self::assertSame(2, $current->metadata()->deliveryCount);
        self::assertSame(0, $current->metadata()->retryCount);
        self::assertEquals($stale->raw(), $current->raw());

        try {
            $stale->acknowledge();
            self::fail('A previous reservation must not settle reclaimed work.');
        } catch (DeliveryLostException) {
            $current->acknowledge();
        }
        try {
            $stale->retry(0);
            self::fail('An expired delivery must remain lost after the new owner settles.');
        } catch (DeliveryLostException $error) {
            self::assertStringContainsString('lost ownership', $error->getMessage());
        }
        self::assertNull($second->receive());
        $first->close();
        $second->close();
    }

    public function testCleanupHonoursItsBudgetAcrossFailureHistoryAndPublicationIdentity(): void
    {
        $queue = $this->newQueue(new QueueConfig('cleanup', 10_000, 10, 0, 0, 2_000, 10, 10), $this->wire());
        $message = new Message('cleaned-once', new MessageType('test.cleanup', 1), 'recoverable');
        $queue->publisher()->publish($message);
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        $delivery->fail(new FailureDetails(FailureReason::Handler));
        $page = $queue->failures()->page(new FailureQuery(1));
        self::assertCount(1, $page->items);
        $failureId = $page->items[0]->failureId;
        $queue->failures()->discard($failureId);

        $history = $queue->cleanup(1);
        self::assertSame(1, $history->failuresDeleted);
        self::assertSame(0, $history->messagesDeleted);
        self::assertNull($queue->failures()->find($failureId));

        $ledger = $queue->cleanup(1);
        self::assertSame(1, $ledger->messagesDeleted);
        self::assertSame(0, $ledger->failuresDeleted);
        $queue->publisher()->publish($message);
        $redelivered = $receiver->receive();
        self::assertNotNull($redelivered);
        self::assertEquals($message, $this->wire()->decode($redelivered->raw()));
        $redelivered->acknowledge();
        $receiver->close();
    }

    #[TestWith(['Asia/Tokyo'])]
    #[TestWith(['America/New_York'])]
    public function testCleanupRespectsUtcRetentionAcrossTimeZones(string $timezone): void
    {
        $previous = date_default_timezone_get();
        date_default_timezone_set($timezone);
        try {
            [$queue, $id, $receiver, $message] = $this->discardedHistory('retention', 'same-id');

            $result = $queue->cleanup(10);
            self::assertSame(0, $result->failuresDeleted);
            self::assertSame(1, $result->messagesDeleted);
            self::assertSame(1, $result->historiesDetached);
            self::assertNotNull($queue->failures()->find($id));
            $queue->publisher()->publish($message);
            $again = $receiver->receive();
            self::assertNotNull($again);
            self::assertEquals($message, $this->wire()->decode($again->raw()));
            $again->acknowledge();
            $receiver->close();
        } finally {
            date_default_timezone_set($previous);
        }
    }

    /** @return array{MySqlQueue|SqliteQueue, string, ReceiverInterface, Message} */
    protected function discardedHistory(string $name, string $messageId): array
    {
        $queue = $this->newQueue(new QueueConfig($name, 10_000, 10, 0, 3_600_000, 2_000, 10, 10), $this->wire());
        $message = new Message($messageId, new MessageType('test.cleanup', 1), 'recoverable');
        $queue->publisher()->publish($message);
        $receiver = $queue->receiver();
        $delivery = $receiver->receive();
        self::assertNotNull($delivery);
        $delivery->fail(new FailureDetails(FailureReason::Handler));
        $failures = $queue->failures();
        $id = $failures->page(new FailureQuery(1))->items[0]->failureId;
        $failures->discard($id);
        return [$queue, $id, $receiver, $message];
    }

    protected function wire(): JsonMessageCodec
    {
        return new JsonMessageCodec(new MessageLimits(4096, 16384, 2048, 8));
    }

    private function config(string $name, int $leaseMilliseconds = 10_000): QueueConfig
    {
        return new QueueConfig($name, $leaseMilliseconds, 10, 60_000, 60_000, 2_000, 10, 10);
    }
}
