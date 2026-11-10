<?php

declare(strict_types=1);

namespace GalacticShrine\Ender\Bridge\RabbitMqMessenger;

/** Channel-scoped, unacknowledged delivery. */
final readonly class RabbitMqDelivery
{
    public function __construct(public string $Receipt, public string $Body) {}
}
