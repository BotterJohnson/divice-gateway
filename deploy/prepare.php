<?php
// 在目标机读取原应用配置，校验依赖并按需创建独立的幂等记录表。
ini_set('display_errors', '0');
error_reporting(E_ALL);
try {
    $root = getcwd();
    define('APP_PATH', $root.'/application/');
    require $root.'/thinkphp/base.php';
    $config = require APP_PATH.'database.php';
    $prefix = $config['prefix'];
    if (!preg_match('/^[a-zA-Z0-9_]*$/D', $prefix)) {
        throw new RuntimeException('invalid table prefix');
    }
    $dsn = 'mysql:host='.$config['hostname'].';port='.$config['hostport'].';dbname='.$config['database'];
    $db = new PDO($dsn, $config['username'], $config['password'], [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]);
    $table = $prefix.'gateway_delivery';
    $action = $argv[1] ?? 'check';
    if ($action === 'schema') {
        $db->exec("CREATE TABLE IF NOT EXISTS $table (
            event_key VARCHAR(191) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
            token VARCHAR(64) CHARACTER SET ascii NOT NULL,
            created_at BIGINT UNSIGNED NOT NULL
        ) ENGINE=InnoDB");
        $db->query("SELECT event_key, token, created_at FROM $table LIMIT 0");
        exit;
    }
    $app = $root.'/swooleyun/redisyun/gfun.php';
    require $app;
    $redis = gfun::my_redis();
    if (!$redis->ping()) {
        throw new RuntimeException('redis ping failed');
    }
    if ($action === 'drain') {
        $active = $db->query("SELECT COUNT(*) FROM $table WHERE event_key LIKE 'ota:%'")->fetchColumn();
        $pending = $redis->zCard('redisyun:cb:pending');
        echo "OTA=$active pending=$pending\n";
        exit(($active || $pending) ? 2 : 0);
    }
    // 从原服务在本机使用的配置生成受限文件，避免在命令行或本地包中携带凭据。
    $secret = getenv('REDIS_PASSWORD');
    if (!$secret) {
        if (!preg_match('/auth\(getenv\([^)]*\)\s*\?:\s*"([^"]*)"/', file_get_contents($app), $match)) {
            throw new RuntimeException('Redis configuration unavailable');
        }
        $secret = $match[1];
    }
    if (!$redis->select(12) || !$redis->ping() || !$redis->select(0)) {
        throw new RuntimeException('Redis DB12/0 unavailable');
    }
    $settings = [
        'REDIS_HOST' => getenv('REDIS_HOST') ?: '127.0.0.1',
        'REDIS_PORT' => getenv('REDIS_PORT') ?: '6379',
        'REDIS_PASSWORD' => $secret, 'REDIS_PASSWD' => $secret,
        'DEVICE_RELAY_HOST' => '127.0.0.1', 'DEVICE_RELAY_BIND' => '127.0.0.1',
        'DEVICE_RELAY_PORT' => '7519', 'DEVICE_RELAY_SECRET' => bin2hex(random_bytes(32)),
        'REDISYUN_COALESCE_HEARTBEAT' => 'false',
    ];
    foreach ($settings as $name => $value) {
        if (strpbrk($value, "\r\n'") !== false) {
            throw new RuntimeException('Unsupported configuration format');
        }
        if ($action === 'environment') {
            echo $name."='".$value."'\n";
        }
    }
} catch (Throwable $e) {
    fwrite(STDERR, "Gateway preflight failed: ".get_class($e)." at line ".$e->getLine()."\n");
    exit(1);
}
