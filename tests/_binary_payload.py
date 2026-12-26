"""Binary input shared by driver-boundary and live round-trip tests."""


class HookedBytes(bytes):
    """Raise on framing by reported length and offer a different byte export."""

    def __len__(self) -> int:
        raise AssertionError("driver measured a subclass")

    def __bytes__(self) -> bytes:
        return b"alias"

    def __buffer__(self, flags: int) -> memoryview:
        return memoryview(b"alias")
