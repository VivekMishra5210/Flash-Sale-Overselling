"""Every route of the API and who may call it. A route that is missing here fails
test_every_route_is_classified: decide first whose data it may show, then add it.

The merchant routes also need a request in test_merchant_separation.py, which calls each of them
with another merchant's ids.
"""

MERCHANT = {
    "POST /v1/products",
    "GET /v1/products/{product_id}",
    "POST /v1/sales",
    "GET /v1/sales/{sale_id}",
    "GET /v1/sales/{sale_id}/stats",
}
# The merchant is the one of the sale, reservation or order in the URL.
BUYER = {
    "POST /v1/sales/{sale_id}/queue",
    "GET /v1/sales/{sale_id}/queue/{ticket_id}",
    "POST /v1/sales/{sale_id}/reservations",
    "DELETE /v1/reservations/{reservation_id}",
    "POST /v1/reservations/{reservation_id}/checkout",
    "GET /v1/orders/{order_id}",
}
PROVIDER = {"POST /v1/webhooks/payments/{provider}"}
ADMIN = {
    "GET /admin/sales/{sale_id}/invariants",
    "POST /admin/sales/{sale_id}/reset",
    "POST /admin/reconcile",
}
NO_DATA = {
    "GET /healthz",
    "GET /readyz",
    "GET /dev/checkout",
    "GET /docs",
    "GET /docs/oauth2-redirect",
    "GET /redoc",
    "GET /openapi.json",
}
EVERY_ROUTE = MERCHANT | BUYER | PROVIDER | ADMIN | NO_DATA
