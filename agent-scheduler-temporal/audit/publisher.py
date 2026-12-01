"""The audit publisher's interface. The executor depends on this, never on Kafka or a file."""
from typing import Protocol

from audit.models import AuditEvent


class AuditUnavailable(Exception):
    """The event could not be made durable (the broker is down, did not acknowledge, or timed out)."""


class AuditRejected(Exception):
    """The stream refused this event for good (for example it is larger than the broker's limit). Retrying cannot help."""


class AuditPublisher(Protocol):
    def publish(self, event: AuditEvent) -> None:
        """Returns only when the event is durable: for Kafka that is the broker's acknowledgement from all in-sync
        replicas (acks=all), never just "handed to the client's buffer". Raises AuditUnavailable otherwise.

        The caller treats a failure as fail closed: if the event before an effect cannot be published, the effect
        does not happen. Publishing the same event_id twice is allowed (at-least-once); the writer drops duplicates."""

    def close(self) -> None: ...
