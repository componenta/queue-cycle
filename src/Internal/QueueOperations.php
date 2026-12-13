<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle\Internal;

use Componenta\Clock\MonotonicClock;
use Componenta\Clock\MonotonicClockInterface;
use Componenta\Clock\NativeSleeper;
use Componenta\Clock\SleeperInterface;
use Componenta\Queue\Cycle\CleanupResult;
use Componenta\Queue\Cycle\QueueConfig;
use Componenta\Queue\Cycle\TransactionalPublisher;
use Componenta\Queue\FailedMessageStoreInterface;
use Componenta\Queue\MessageCodecInterface;
use Componenta\Queue\PublisherInterface;
use Componenta\Queue\ReceiverInterface;
use Cycle\Database\DatabaseInterface;

/** @internal */
trait QueueOperations
{
    private readonly Store $store;
    private readonly MessageCodecInterface $codec;

    private static function createStore(DatabaseInterface $database, QueueConfig $config, Dialect $dialect): Store
    {
        return new Store(new Connection($database, $config->ioTimeoutMilliseconds, $dialect), $config);
    }

    public function publisher(): PublisherInterface
    {
        return new Publisher($this->store, $this->codec);
    }

    public function receiver(
        MonotonicClockInterface $clock = new MonotonicClock(),
        SleeperInterface $sleeper = new NativeSleeper(),
    ): ReceiverInterface {
        return new Receiver($this->store, $clock, $sleeper);
    }

    public function failures(): FailedMessageStoreInterface
    {
        return new FailedMessageStore($this->store);
    }

    public function transactionalPublisher(): TransactionalPublisher
    {
        return new TransactionalPublisher($this->store, $this->codec);
    }

    public function cleanup(int $limit): CleanupResult
    {
        return $this->store->cleanup($limit);
    }
}
