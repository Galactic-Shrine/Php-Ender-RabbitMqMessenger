<?php

declare(strict_types=1);

namespace GalacticShrine\Ender\Bridge\RabbitMqMessenger;

use GalacticShrine\Translation\Contracts\ExceptionMessages;
use RuntimeException;

/**
 * Adapter for php-amqplib v3.x AMQPChannel. The connection is owned by the caller.
 * Use TLS credentials, durable queues, publisher confirms and broker DLX policies
 * in production. No network connection is established in the constructor.
 */
final readonly class PhpAmqpLibChannel implements RabbitMqChannelInterface
{
    public function __construct(private object $Channel)
    {
        if (!class_exists(\PhpAmqpLib\Channel\AMQPChannel::class)
            || !$Channel instanceof \PhpAmqpLib\Channel\AMQPChannel) {
            $Exception = new RuntimeException('php-amqplib/php-amqplib ^3.7 and an AMQPChannel are required.');
            if (class_exists(ExceptionMessages::class)) {
                ExceptionMessages::Attach(
                    $Exception,
                    'ender.messenger.channel_unavailable',
                );
            }
            throw $Exception;
        }
    }

    public function DeclareDurableQueue(string $Queue): void
    {
        $this->Channel->queue_declare($Queue, false, true, false, false);
    }

    public function Publish(string $Queue, string $Body): void
    {
        $Message = new \PhpAmqpLib\Message\AMQPMessage($Body, [
            'content_type' => 'application/json', 'delivery_mode' => 2,
        ]);
        $this->Channel->basic_publish($Message, '', $Queue);
    }

    public function Pull(string $Queue): ?RabbitMqDelivery
    {
        $Message = $this->Channel->basic_get($Queue, false);
        if ($Message === null || $Message === false) { return null; }
        return new RabbitMqDelivery((string) $Message->getDeliveryTag(), (string) $Message->getBody());
    }

    public function Acknowledge(string $Receipt): void
    {
        $this->Channel->basic_ack((int) $Receipt);
    }

    public function NegativeAcknowledge(string $Receipt, bool $Requeue): void
    {
        $this->Channel->basic_nack((int) $Receipt, false, $Requeue);
    }
}
