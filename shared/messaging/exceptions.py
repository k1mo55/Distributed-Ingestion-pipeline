

class MessagingError(Exception):
    """Base exception for all messaging-related errors."""
    pass


class BrokerConnectionError(MessagingError):
    """Raised when broker connection or initialization fails."""
    pass


class PublisherStateError(MessagingError):
    """Raised when the publisher is in an invalid lifecycle state."""
    pass


class MessagePublishError(MessagingError):
    """Raised when message publication fails or cannot be confirmed."""
    pass


class BrokerCloseError(MessagingError):
    """Raised when broker resource cleanup fails."""
    pass