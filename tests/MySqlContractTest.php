<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle\Tests;

use Componenta\Queue\Codec\JsonMessageCodec;
use Componenta\Queue\Cycle\MySqlQueue;
use Componenta\Queue\Cycle\QueueConfig;
use Componenta\Queue\Cycle\Schema;
use Componenta\Queue\Exception\TransportException;
use Componenta\Queue\Message;
use Componenta\Queue\MessageCodecInterface;
use Componenta\Queue\MessageLimits;
use Componenta\Queue\MessageType;
use Componenta\Queue\OperationOutcome;
use Cycle\Database\Config\MySQL\DsnConnectionConfig;
use Cycle\Database\Config\MySQLDriverConfig;
use Cycle\Database\Database;
use Cycle\Database\Driver\MySQL\MySQLDriver;
use PDO;

final class MySqlContractTest extends NativeSqlQueueContract
{
    private ?PDO $admin = null;
    private ?string $schema = null;
    private string $dsn;
    private string $user;
    private string $password;

    protected function setUp(): void
    {
        $port = getenv('QUEUE_TEST_MYSQL_PORT');
        if ($port === false || $port === '') {
            self::markTestSkipped('Set QUEUE_TEST_MYSQL_PORT to an isolated loopback MySQL test server.');
        }
        self::assertMatchesRegularExpression('/\A[1-9]\d{0,4}\z/', $port);
        self::assertLessThanOrEqual(65535, (int) $port);

        $this->user = (string) (getenv('QUEUE_TEST_MYSQL_USER') ?: 'root');
        $this->password = (string) getenv('QUEUE_TEST_MYSQL_PASSWORD');
        $this->dsn = 'mysql:host=127.0.0.1;port=' . $port . ';charset=utf8mb4';
        $this->admin = new PDO($this->dsn, $this->user, $this->password, [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
        $this->schema = 'queue_test_' . bin2hex(random_bytes(6));
        $this->admin->exec('CREATE DATABASE ' . $this->schema . ' CHARACTER SET utf8mb4');

        $this->database = $this->connect($this->schema);
        Schema::install($this->database);
    }

    protected function tearDown(): void
    {
        if (isset($this->database)) {
            unset($this->database);
        }
        if ($this->admin !== null && $this->schema !== null) {
            $this->admin->exec('DROP DATABASE IF EXISTS ' . $this->schema);
        }
    }

    public function testConnectionFailureBeforeQueueOperationsIsNotApplied(): void
    {
        $database = $this->connect($this->schema . '_missing');
        $codec = new JsonMessageCodec(new MessageLimits(4096, 16384, 2048, 8));
        $queue = new MySqlQueue($database, new QueueConfig('jobs', 10_000, 10, 0, 0, 2_000, 10, 10), $codec);
        $message = new Message('before-connection', new MessageType('test.connection', 1), 'recoverable');

        $operations = [
            'publish' => static fn () => $queue->publisher()->publish($message),
            'receive' => static fn () => $queue->receiver()->receive(),
            'install' => static fn () => Schema::install($database),
            'stage' => static fn () => $queue->transactionalPublisher()->stage($message),
        ];
        foreach ($operations as $name => $operation) {
            try {
                $operation();
                self::fail("$name should report that its connection attempt failed.");
            } catch (TransportException $error) {
                self::assertSame(OperationOutcome::NotApplied, $error->outcome, $name);
                self::assertInstanceOf(\PDOException::class, $error->getPrevious(), $name);
            }
        }
    }

    public function testCleanupSkipsLockedFailureHistoryUntilReleased(): void
    {
        [$queue, $id, $receiver] = $this->discardedHistory('locked', 'locked-once');
        $receiver->close();

        self::assertNotNull($this->schema);
        $other = $this->connect($this->schema);
        $other->begin();
        try {
            $lock = $other->query('SELECT failure_id FROM queue_failures WHERE failure_id = :id FOR UPDATE', ['id' => $id]);
            self::assertSame($id, $lock->fetch()['failure_id']);
            $lock->close();

            $blocked = $queue->cleanup(10);
            self::assertSame(0, $blocked->messagesDeleted);
            self::assertSame(0, $blocked->historiesDetached);
            self::assertSame(0, $blocked->failuresDeleted);
        } finally {
            $other->rollback();
        }

        $released = $queue->cleanup(10);
        self::assertSame(1, $released->messagesDeleted);
        self::assertSame(1, $released->historiesDetached);
        self::assertSame(0, $released->failuresDeleted);
        self::assertNotNull($queue->failures()->find($id));
    }

    private function connect(string $schema): Database
    {
        $driver = MySQLDriver::create(new MySQLDriverConfig(
            connection: new DsnConnectionConfig(
                dsn: $this->dsn . ';dbname=' . $schema,
                user: $this->user,
                password: $this->password === '' ? null : $this->password,
                options: [\Pdo\Mysql::ATTR_INIT_COMMAND => 'SET NAMES utf8mb4'],
            ),
            reconnect: false,
            timezone: 'UTC',
            queryCache: false,
        ));

        return new Database('queue', '', $driver);
    }

    protected function newQueue(QueueConfig $config, MessageCodecInterface $codec): MySqlQueue
    {
        return new MySqlQueue($this->database, $config, $codec);
    }
}
