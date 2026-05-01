import random
import httpx
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type


class GatewayError(Exception):
    pass


class GatewayTimeoutError(Exception):
    pass


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=5),
    retry=retry_if_exception_type((GatewayTimeoutError, GatewayError)),
    before_sleep=lambda kwargs: logger.warning(
        f"Retrying gateway call, attempt {kwargs.kwargs.get('attempt', 'unknown')}"
    ),
)
async def call_external_gateway(payment_id: int, gateway_url: str, timeout: float) -> bool:
    """
    Имитация вызова внешнего шлюза.
    Генерирует случайные ошибки для тестирования ретраев.
    """
    rand_val = random.random()
    if rand_val < 0.3:
        raise GatewayTimeoutError("Simulated connection timeout")
    if rand_val < 0.5:
        raise GatewayError("Simulated 500 Internal Server Error")

    async with httpx.AsyncClient(timeout=timeout) as client:
        try:
            response = await client.get(gateway_url)
            response.raise_for_status()
            logger.info(f"Gateway success for payment {payment_id}")
            return True
        except httpx.TimeoutException as e:
            logger.error(f"Gateway timeout for payment {payment_id}: {e}")
            raise GatewayTimeoutError("External gateway timeout")
        except httpx.HTTPStatusError as e:
            logger.error(f"Gateway HTTP error for payment {payment_id}: {e}")
            raise GatewayError(f"Gateway returned {e.response.status_code}")
