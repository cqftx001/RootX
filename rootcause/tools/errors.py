"""The one exception a backend may raise. Driver messages never leave the backend: they can hold SQL
literals, account names and addresses."""

from rootcause.contracts.base import ErrorCode


class ToolFailure(Exception):
    def __init__(self, code: ErrorCode, message: str, *, no_data: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.no_data = no_data  # the source answered, but holds nothing for this question
