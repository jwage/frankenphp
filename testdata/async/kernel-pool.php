<?php
// Async worker for a Symfony app: one booted kernel per request in flight, so
// overlapping requests share no RequestStack, router context or unit of work.
// APP_ROOT points at the application.
require getenv('APP_ROOT') . '/vendor/autoload.php';

use Symfony\Component\HttpFoundation\Request;

$idle = [];

$handler = static function () use (&$idle) {
    $kernel = array_pop($idle);
    if ($kernel === null) {
        $kernel = new App\Kernel('prod', false);
        $kernel->boot();
    }
    try {
        $request = Request::createFromGlobals();
        $response = $kernel->handle($request);
        $response->send();
        $kernel->terminate($request, $response);
    } finally {
        $idle[] = $kernel;
    }
};

while (frankenphp_handle_request($handler)) {
}
