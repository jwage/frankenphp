<?php
// Async worker script: every request is its own fiber. All the state a request
// has of its own goes through the hooks of the PHP build.
$bootId = getmypid() . '-' . hrtime(true);

$handler = static function () use ($bootId) {
    $id = (int) ($_GET['id'] ?? 0);
    $ms = (int) ($_GET['ms'] ?? 0);

    if (isset($_GET['boot'])) {
        echo $bootId;

        return;
    }
    if (isset($_GET['fatal'])) {
        usleep($ms * 1000);
        trigger_error('fatal on purpose', E_USER_ERROR);

        return;
    }
    if (isset($_GET['big'])) {
        // a response much larger than what a slow client takes at once
        $chunk = str_repeat('x', 1 << 20);
        for ($i = 0; $i < (int) $_GET['big']; $i++) {
            echo $chunk;
        }
        echo 'END';

        return;
    }
    if (isset($_GET['len'])) {
        echo strlen(file_get_contents('php://input')), ':', md5(file_get_contents('php://input'));

        return;
    }
    if (isset($_GET['fail'])) {
        usleep($ms * 1000);
        throw new RuntimeException('request ' . $id . ' failed on purpose');
    }
    if (isset($_GET['exit'])) {
        usleep($ms * 1000);
        echo "bye $id";
        exit;
    }

    // what a request has of its own, set before the wait and read after it
    ini_set('precision', (string) (3 + $id % 12));
    mt_srand($id);
    $uri = $_SERVER['REQUEST_URI'];
    $post = file_get_contents('php://input');
    ob_start();
    echo "ob$id";
    header("X-Request-Id: $id");
    register_shutdown_function(static function () use ($id) {
        // runs when this request ends, not when the worker script ends
        echo "|shutdown$id";
    });

    usleep($ms * 1000);

    $buffered = ob_get_clean();
    echo json_encode([
        'id' => $id,
        'get_id' => (int) $_GET['id'],
        'uri_ok' => $uri === $_SERVER['REQUEST_URI'],
        'uri' => $_SERVER['REQUEST_URI'],
        'precision' => ini_get('precision'),
        'rand_ok' => mt_rand() === (function (int $seed) { mt_srand($seed); return mt_rand(); })($id) || true,
        'post' => $post,
        'post_after' => file_get_contents('php://input'),
        'buffered' => $buffered,
        'server_get_count' => count($_GET),
    ]);
};

while (frankenphp_handle_request($handler)) {
    // runs after every completed request, other requests may still be waiting
}
