"""A page to pay by hand with Razorpay's browser checkout. Mounted only when ENVIRONMENT=dev
(app/main.py). Not a storefront: it calls the same public endpoints any client would.

The file contains no keys. The browser gets the public key id from the checkout answer.
"""

from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import FileResponse

PAGE = Path(__file__).with_name("dev_checkout.html")

router = APIRouter(prefix="/dev", include_in_schema=False)


@router.get("/checkout")
async def checkout_page() -> FileResponse:
    return FileResponse(PAGE, media_type="text/html")
