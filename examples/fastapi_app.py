from fastapi import FastAPI

from vaulkey import IdempotencyMiddleware

app = FastAPI()
app.add_middleware(IdempotencyMiddleware)


@app.post("/payments")
async def create_payment(payload: dict):
    return {"status": "charged", "payload": payload}
