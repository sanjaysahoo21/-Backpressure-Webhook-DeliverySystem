# Security Verification

The subscriber simulator verifies every webhook request before processing:

- Required headers must be present.
- `X-Webhook-Version` must be `v1`.
- `X-Webhook-Timestamp` must be within `WEBHOOK_TIMESTAMP_TOLERANCE_SECONDS`.
- `X-Webhook-Signature` must match `sha256=<hmac>` over the exact raw request body.
- `X-Request-ID` is stored with Redis `SET NX EX` to prevent duplicate side effects.

## Attack Script

Run:

```bash
python attack.py
```

Expected results:

| Scenario | Expected status |
| --- | --- |
| Tampered body with signature for original body | `401` or `403` |
| Replay with timestamp older than tolerance | `400` |
| Missing `X-Webhook-Signature` | `401` or `403` |
| Incorrect `X-Webhook-Version` | `400` |
| 1000 requests with same `X-Request-ID` | First `200`, following `200` as idempotent duplicates |

The duplicate flood is expected to return `200` for duplicates because the request is authentic and fresh; the security property is that the side effect is written only once.
