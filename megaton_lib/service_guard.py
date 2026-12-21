"""Declarations and write sequencing for cooperating service adapters.

This is not an isolation boundary. In-process code can call an API directly.
"""

from dataclasses import dataclass

from .audit_log import write_audit

FORBIDDEN_EFFECTS = frozenset({"send", "delete", "publish", "permission_change"})


class ForbiddenOperationError(ValueError):
    """The operation is undeclared or inconsistent with its effects."""


class AccountMismatchError(ValueError):
    """The expected account is missing or does not match the service identity."""


class WriteOutcomeUnknown(RuntimeError):
    """The write may have succeeded. Inspect the service before trying again."""

    def __init__(self, exception_type):
        self.exception_type = exception_type
        super().__init__(f"Write outcome unknown ({exception_type})")


class ReadbackFailed(RuntimeError):
    """The write completed, but its result could not be verified."""

    def __init__(self, exception_type):
        self.exception_type = exception_type
        super().__init__(f"Write completed but readback failed ({exception_type})")


@dataclass(frozen=True)
class Operation:
    name: str
    kind: str
    effects: tuple[str, ...] = ()


class ServiceGuard:
    def __init__(self, service, operations):
        self.service = service
        self._operations = {}
        for op in operations:
            if isinstance(op.effects, str):
                raise ForbiddenOperationError("Effects must be a collection of tags")
            effects = tuple(op.effects)
            if (op.name in self._operations or op.kind not in ("read", "write")
                    or bool(effects) != (op.kind == "write")
                    or any(not isinstance(tag, str) or not tag.strip() or tag in FORBIDDEN_EFFECTS for tag in effects)):
                raise ForbiddenOperationError(f"Invalid operation declaration: {op.name}")
            self._operations[op.name] = Operation(op.name, op.kind, effects)

    def operation(self, name):
        if name not in self._operations:
            raise ForbiddenOperationError(f"Undeclared operation: {name}")
        return self._operations[name]

    def is_write(self, name):
        return self.operation(name).kind == "write"

    @staticmethod
    def check_account(expected, actual):
        if not expected or not expected.strip() or not actual or expected.casefold() != actual.casefold():
            raise AccountMismatchError("Service account does not match the expected account")
        return actual

    def run_write(self, name, *, account, apply, preview, write, readback=None, details=None,
                  record_result=True):
        """Pass the single write's return value to readback. Neither callback is retried."""
        if not self.is_write(name):
            raise ForbiddenOperationError(f"Not a write operation: {name}")
        if apply is not True:
            return preview()
        if not account or not account.strip():
            raise AccountMismatchError("A checked account is required")
        fields = dict(operation=name, account=account, apply=True, details=details)
        write_audit(self.service, **fields, phase="before_write", ok=True, count=0)
        failure = WriteOutcomeUnknown
        try:
            result = write()
            if readback is not None:
                failure = ReadbackFailed
                result = readback(result)
        except Exception as exc:
            exception_type = type(exc).__name__
            if record_result:
                write_audit(self.service, **fields, phase="result", ok=False, exception=exception_type, count=0)
            raise failure(exception_type) from exc
        if record_result:
            write_audit(self.service, **fields, phase="result", ok=True, count=1)
        return result
