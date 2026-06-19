import asyncio

from sdk.client import IdempotencyAsyncClient


async def main() -> None:
    async with IdempotencyAsyncClient(service="billing") as client:
        response = await client.post(
            "http://localhost:8000/proxy",
            operation="create-payment",
            json={"customer_id": "cus_123", "amount": 4200},
            headers={
                "X-Forward-Method": "POST",
                "X-Forward-Path": "/payments",
            },
        )
        print(response.status_code, response.text)
        print("replayed:", response.headers.get("X-Idempotent-Replayed"))


asyncio.run(main())
