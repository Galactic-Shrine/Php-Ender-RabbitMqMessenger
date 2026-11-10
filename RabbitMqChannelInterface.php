<?php

declare(strict_types=1);

namespace GalacticShrine\Ender\Bridge\RabbitMqMessenger;

/** Minimal RabbitMQ channel API; also testable without a live broker. */
interface RabbitMqChannelInterface
{
    public function DeclareDurableQueue(string $Queue): void;
    public function Publish(string $Queue, string $Body): void;
    public function Pull(string $Queue): ?RabbitMqDelivery;
    public function Acknowledge(string $Receipt): void;
    public function NegativeAcknowledge(string $Receipt, bool $Requeue): void;
}
