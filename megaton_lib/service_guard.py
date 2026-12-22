"""Declarations and write sequencing for cooperating service adapters.

This is not an isolation boundary. In-process code can call an API directly.
"""

from dataclasses import dataclass

from .audit_log import write_audit

ALLOWED_EFFECTS = frozenset({"create", "update", "label"})
FORBIDDEN_EFFECTS = frozenset({"send", "delete", "publish", "permission_change"})
if ALLOWED_EFFECTS & FORBIDDEN_EFFECTS:
    raise RuntimeError("Allowed and forbidden service effects overlap")

NO_READBACK = object()


class ForbiddenOperationError(ValueError):
    """The operation is undeclared or inconsistent with its effects."""


class AccountMismatchError(ValueError):
    """The expected account is missing or does not match the service identity."""


class WriteOutcomeUnknown(RuntimeError):
    """The write may have succeeded. Inspect the service before trying again."""

    def __init__(self, original):
        self.original = original
        self.exception_type = type(original).__name__
        super().__init__(f"Write outcome unknown ({self.exception_type})")


class ReadbackFailed(RuntimeError):
    """The write completed, but its result could not be verified."""

    def __init__(self, original):
        self.original = original
        self.exception_type = type(original).__name__
        super().__init__(f"Write completed but readback failed ({self.exception_type})")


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
            effects = tuple(tag.strip().lower() if isinstance(tag, str) else "" for tag in op.effects)
            if (op.name in self._operations or op.kind not in ("read", "write")
                    or bool(effects) != (op.kind == "write")
                    or not ALLOWED_EFFECTS.issuperset(effects)):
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

    def run_write(self, name, *, account, apply, preview, write, readback, details=None,
                  record_result=True):
        """Require a nonempty, truthy result from readback after a single write.

        Use NO_READBACK only when the adapter verifies the write itself.
        """
        if not self.is_write(name):
            raise ForbiddenOperationError(f"Not a write operation: {name}")
        if readback is not NO_READBACK and not callable(readback):
            raise TypeError("readback must be a callable or NO_READBACK")
        if apply is not True:
            return preview()
        if not account or not account.strip():
            raise AccountMismatchError("A checked account is required")
        fields = dict(operation=name, account=account, apply=True,
                      details=details.copy() if details is not None else None)
        write_audit(self.service, **fields, phase="before_write", ok=True, count=0)
        failure = WriteOutcomeUnknown
        try:
            result = write()
            if readback is not NO_READBACK:
                failure = ReadbackFailed
                result = readback(result)
                if not result:
                    raise ValueError("Readback did not confirm the write")
        except Exception as exc:
            error = failure(exc)
            if record_result:
                write_audit(self.service, **fields, phase="result", ok=False, exception=error.exception_type, count=0)
            raise error from None
        if record_result:
            write_audit(self.service, **fields, phase="result", ok=True, count=1)
        return result
