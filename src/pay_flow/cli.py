import asyncio
import typer
import uvicorn
from loguru import logger

app_cli = typer.Typer(help="Pay-Flow Fintech Microservice CLI")


@app_cli.command()
def api(
    host: str = typer.Option("0.0.0.0", help="Host to bind"),
    port: int = typer.Option(8000, help="Port to bind"),
    reload: bool = typer.Option(False, help="Enable auto-reload for dev")
):
    """Запуск FastAPI сервера."""
    logger.info(f"Starting API server on {host}:{port}")
    uvicorn.run(
        "pay_flow.main:app",
        host=host,
        port=port,
        reload=reload
    )


@app_cli.command()
def workers():
    """Запуск фоновых воркеров"""
    logger.info("Starting background workers...")

    from _pay_flow.workers.consumer import run_rabbitmq_consumer, run_outbox_poller

    async def start_workers():
        try:
            await asyncio.gather(
                run_outbox_poller(),
                run_rabbitmq_consumer()
            )
        except asyncio.CancelledError:
            logger.info("Workers received shutdown signal.")

    asyncio.run(start_workers())


if __name__ == "__main__":
    app_cli()