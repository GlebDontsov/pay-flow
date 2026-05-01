import contextlib
from loguru import logger
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from _pay_flow.api.router import router
from _pay_flow.db.engine import engine
from _pay_flow.db.models import Base


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield
    await engine.dispose()


app = FastAPI(
    title="Async Payments Service",
    version="0.1.0",
    lifespan=lifespan
)
app.include_router(router)


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    logger.error(f"Unhandled exception: {exc}")
    return JSONResponse(status_code=500, content={"detail": "Internal server error"})