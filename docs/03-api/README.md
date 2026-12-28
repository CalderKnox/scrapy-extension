# API Reference

**Use the public package exports and implement only the roles your backend
supports.** Check the interface contract for failure behavior and the codec
contract for data that other workers must read.

## Contents

| Document | Description |
| -------- | ----------- |
| [Backend Interfaces](backend-interfaces.md) | Contracts for `Backend`, `QueueBackend`, `SetBackend`, and `StorageBackend` |
| [JSON Codec](json-codec.md) | Wire contract for `Serializer` / `JSONSerializer` queue and storage payloads |
| [Package Surface](package-surface.md) | Public exports, lazy imports, the backend registry, and the error hierarchy |

## Changing a contract

Check the [stability policy](../../.github/STABILITY.md) before changing a
public interface. Propose significant changes in [an RFC](../00-rfcs/).
Document the accepted behavior here and verify it against the implementation.
