<?php

declare(strict_types=1);

namespace GalacticShrine\Ender\Bridge\RabbitMqMessenger;

use GalacticShrine\Translation\Contracts\ExceptionMessages;
use GalacticShrine\Ender\Contracts\Identity\IdentifierFactoryInterface;
use GalacticShrine\Ender\Messenger\Envelope;
use GalacticShrine\Ender\Messenger\Serialization\MessageCodecInterface;
use GalacticShrine\Ender\Messenger\Transport\TransportInterface;
use InvalidArgumentException;
use JsonException;
use LogicException;
use RuntimeException;
use WeakMap;

/** AMQP 0-9-1 durable-queue transport with manual acknowledgement. At-least-once delivery. */
final class RabbitMqTransport implements TransportInterface
{
    /** @var WeakMap<Envelope,string> */
    private WeakMap $Pending;

    public function __construct(
        private readonly RabbitMqChannelInterface $Channel,
        private readonly IdentifierFactoryInterface $Ids,
        private readonly MessageCodecInterface $Codec,
        private readonly string $Queue = 'ender.default',
    ) {
        if (!preg_match('/\A[a-zA-Z0-9_.-]{1,128}\z/D', $Queue)) {
            $Exception = new InvalidArgumentException('Invalid RabbitMQ queue name.');
            if (class_exists(ExceptionMessages::class)) {
                ExceptionMessages::Attach(
                    $Exception,
                    'ender.messenger.queue_name_invalid',
                );
            }
            throw $Exception;
        }
        $this->Pending = new WeakMap();
        $this->Channel->DeclareDurableQueue($Queue);
    }

    public function Send(Envelope $Envelope): void
    {
        $Encoded = $this->Codec->Encode($Envelope->Message);
        $Body = json_encode([
            'id_type' => $Envelope->Id->GetType(),
            'id_value' => $Envelope->Id->ToStorageString(),
            'type' => $Encoded['type'],
            'payload' => $Encoded['payload'],
        ], JSON_THROW_ON_ERROR | JSON_UNESCAPED_UNICODE);
        $this->Channel->Publish($this->Queue, $Body);
    }

    public function Receive(): ?Envelope
    {
        $Delivery = $this->Channel->Pull($this->Queue);
        if ($Delivery === null) { return null; }
        try {
            $Wire = json_decode($Delivery->Body, true, 32, JSON_THROW_ON_ERROR);
            if (!is_array($Wire)) {
                $Exception = new RuntimeException('Invalid RabbitMQ message frame.');
                if (class_exists(ExceptionMessages::class)) {
                    ExceptionMessages::Attach(
                        $Exception,
                        'ender.messenger.delivery_invalid',
                    );
                }
                throw $Exception;
            }
            foreach (['id_type', 'id_value', 'type', 'payload'] as $Field) {
                if (!is_string($Wire[$Field] ?? null)) {
                    $Exception = new RuntimeException('Missing RabbitMQ message field: ' . $Field);
                    if (class_exists(ExceptionMessages::class)) {
                        ExceptionMessages::Attach(
                            $Exception,
                            'ender.messenger.delivery_incomplete',
                        );
                    }
                    throw $Exception;
                }
            }
            $Identifier = $this->Ids->FromString($Wire['id_value']);
            if ($Identifier->GetType() !== $Wire['id_type']) {
                $Exception = new RuntimeException('Stored message ID provider differs from the configured provider.');
                if (class_exists(ExceptionMessages::class)) {
                    ExceptionMessages::Attach(
                        $Exception,
                        'ender.messenger.identifier_incompatible',
                    );
                }
                throw $Exception;
            }
            $Message = $this->Codec->Decode($Wire['type'], $Wire['payload']);
        } catch (\Throwable $Error) {
            // Do not poison the queue with invalid content; broker DLX policy should
            // be configured to preserve rejected deliveries for operator review.
            $this->Channel->NegativeAcknowledge($Delivery->Receipt, false);
            $Exception = new RuntimeException('RabbitMQ message could not be decoded.', 0, $Error);
            if (class_exists(ExceptionMessages::class)) {
                ExceptionMessages::Attach(
                    $Exception,
                    'ender.messenger.delivery_unreadable',
                );
            }
            throw $Exception;
        }
        $Envelope = new Envelope($Identifier, $Message);
        $this->Pending[$Envelope] = $Delivery->Receipt;
        return $Envelope;
    }

    public function Acknowledge(Envelope $Envelope): void
    {
        $Receipt = $this->RequirePending($Envelope);
        $this->Channel->Acknowledge($Receipt);
        unset($this->Pending[$Envelope]);
    }

    public function Reject(Envelope $Envelope, bool $Requeue = false): void
    {
        $Receipt = $this->RequirePending($Envelope);
        $this->Channel->NegativeAcknowledge($Receipt, $Requeue);
        unset($this->Pending[$Envelope]);
    }

    private function RequirePending(Envelope $Envelope): string
    {
        $Pending = $this->Pending[$Envelope] ?? null;
        if ($Pending === null) {
            $Exception = new LogicException('Envelope does not belong to this consumer.');
            if (class_exists(ExceptionMessages::class)) {
                ExceptionMessages::Attach(
                    $Exception,
                    'ender.messenger.delivery_owner_invalid',
                );
            }
            throw $Exception;
        }
        return $Pending;
    }
}
