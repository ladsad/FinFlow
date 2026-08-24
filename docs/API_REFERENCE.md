# FinFlow API Reference

## Base URL
`http://localhost:8081`

## Endpoints

### 1. Submit Transaction
Creates a new financial transaction for asynchronous processing.

**Endpoint:** `POST /transactions`  
**Content-Type:** `application/json`

#### Request Payload
| Field | Type | Constraints | Description |
| :--- | :--- | :--- | :--- |
| `id` | UUID | Required | Unique identifier for idempotency |
| `accountId` | String | Required | Account submitting the transaction |
| `amount` | Decimal | `> 0`, `<= 10000` | Transaction amount |
| `currency` | String | ISO 4217 (e.g. `USD`) | 3-letter currency code |
| `type` | Enum | `DEBIT`, `CREDIT` | Type of transaction |
| `timestamp` | ISO 8601 | Required | Client-side timestamp |

#### Example Request
```json
{
  "id": "c3a2e5d8-7b91-4c12-9e8a-1a2b3c4d5e6f",
  "accountId": "ACC-USER-100",
  "amount": 250.00,
  "currency": "USD",
  "type": "DEBIT",
  "timestamp": "2026-08-24T10:00:00Z"
}
```

#### Responses
- **202 Accepted**: Request validated and published to Kafka.
  ```json
  {
    "id": "c3a2e5d8-7b91-4c12-9e8a-1a2b3c4d5e6f",
    "status": "PENDING",
    "message": "Transaction accepted for asynchronous processing"
  }
  ```
- **400 Bad Request**: Validation failed (e.g., negative amount, invalid UUID).

---

### 2. Get Transaction Status
Retrieves the current status of a previously submitted transaction.

**Endpoint:** `GET /transactions/{id}`

#### Example Response (200 OK)
```json
{
  "id": "c3a2e5d8-7b91-4c12-9e8a-1a2b3c4d5e6f",
  "accountId": "ACC-USER-100",
  "amount": 250.00,
  "currency": "USD",
  "type": "DEBIT",
  "status": "PROCESSED",
  "rejectionReason": null
}
```

#### Responses
- **200 OK**: Transaction found. Status will be `PENDING`, `PROCESSED`, or `REJECTED`.
- **404 Not Found**: Transaction ID not found in the local store.

---

## Error Handling
The API follows RFC 7807 (Problem Details for HTTP APIs).
```json
{
  "type": "about:blank",
  "title": "Bad Request",
  "status": 400,
  "detail": "Validation failed",
  "instance": "/transactions"
}
```
