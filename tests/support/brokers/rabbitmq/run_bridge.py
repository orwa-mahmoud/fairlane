"""A publishing bridge in its own process, so a test can measure its memory.

python -m support.brokers.rabbitmq.run_bridge DATABASE_URL RABBITMQ_URL EXCHANGE
"""

import asyncio
import signal
import sys

from fairlane import Bridge, Client
from fairlane.brokers import RabbitExchange, RabbitMQ


async def main(database: str, rabbitmq: str, exchange: str) -> None:
    async with Client.connect(database) as client:
        bridge = Bridge(
            publish_to=RabbitExchange(server=RabbitMQ(url=rabbitmq), name=exchange),
            source="billing",
        )
        loop = asyncio.get_running_loop()
        if sys.platform == "win32":
            signal.signal(signal.SIGINT, lambda *_: loop.call_soon_threadsafe(bridge.stop))
        else:
            loop.add_signal_handler(signal.SIGTERM, bridge.stop)
        await bridge.run(client)


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
