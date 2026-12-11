<?php

declare(strict_types=1);

namespace Componenta\Queue\Cycle\Tests;

use Componenta\Queue\Cycle\MySqlQueue;
use Componenta\Queue\Cycle\QueueConfig;
use Componenta\Queue\Cycle\Schema;
use Componenta\Queue\MessageCodecInterface;
use Cycle\Database\Config\MySQL\DsnConnectionConfig;
use Cycle\Database\Config\MySQLDriverConfig;
use Cycle\Database\Database;
use Cycle\Database\Driver\MySQL\MySQLDriver;
use PDO;

final class MySqlContractTest extends NativeSqlQueueContract
{
    private ?PDO $admin = null;
    private ?string $schema = null;

    protected function setUp(): void
    {
        $port = getenv('QUEUE_TEST_MYSQL_PORT');
        if ($port === false || $port === '') {
            self::markTestSkipped('Set QUEUE_TEST_MYSQL_PORT to an isolated loopback MySQL test server.');
        }
        self::assertMatchesRegularExpression('/\A[1-9]\d{0,4}\z/', $port);
        self::assertLessThanOrEqual(65535, (int) $port);

        $user = (string) (getenv('QUEUE_TEST_MYSQL_USER') ?: 'root');
        $password = (string) getenv('QUEUE_TEST_MYSQL_PASSWORD');
        $dsn = 'mysql:host=127.0.0.1;port=' . $port . ';charset=utf8mb4';
        $this->admin = new PDO($dsn, $user, $password, [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
        $this->schema = 'queue_test_' . bin2hex(random_bytes(6));
        $this->admin->exec('CREATE DATABASE ' . $this->schema . ' CHARACTER SET utf8mb4');

        $driver = MySQLDriver::create(new MySQLDriverConfig(
            connection: new DsnConnectionConfig(
                dsn: $dsn . ';dbname=' . $this->schema,
                user: $user,
                password: $password === '' ? null : $password,
                options: [\Pdo\Mysql::ATTR_INIT_COMMAND => 'SET NAMES utf8mb4'],
            ),
            reconnect: false,
            timezone: 'UTC',
            queryCache: false,
        ));
        $this->database = new Database('queue', '', $driver);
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

    protected function newQueue(QueueConfig $config, MessageCodecInterface $codec): MySqlQueue
    {
        return new MySqlQueue($this->database, $config, $codec);
    }
}
