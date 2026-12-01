

from relay.connectors.base import Destination, Source


class ConnectorError(Exception):
    def __init__(self, message: str, connector=None, operation=None, context=None):
        super().__init__(message)
        self.connector = connector
        self.operation = operation
        self.context = dict(context or {})


class SourceError(ConnectorError):
    def __init__(self, message: str, connector: Source, operation=None, context=None):
        super().__init__(message, connector.name, operation, context)

class DestinationError(ConnectorError):
    def __init__(self, message: str, connector: Destination, operation=None, context=None):
        super().__init__(message, connector.name, operation, context)
