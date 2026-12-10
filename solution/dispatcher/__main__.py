# Usage: python -m dispatcher --db dispatcher.db --out final_state.csv
#
# The process can be killed at any point; running the same command again resumes from the database.
import argparse
import asyncio
import logging
import os

from . import config
from .provider import Provider
from .service import Dispatcher, serve
from .store import Store

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_FIXTURES = os.path.join(HERE, "..", "..", "assignment-b-workflow", "fixtures", "campaigns.json")


def main():
    ap = argparse.ArgumentParser(description="Durable campaign dispatcher")
    ap.add_argument("--fixtures", default=DEFAULT_FIXTURES)
    ap.add_argument("--db", default="dispatcher.db")
    ap.add_argument("--out", default="final_state.csv")
    ap.add_argument("--provider", default="http://127.0.0.1:8099")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8200)
    ap.add_argument("--log-level", default="INFO")
    a = ap.parse_args()
    logging.basicConfig(level=a.log_level, format="%(asctime)s %(levelname)s %(message)s")

    cfg = config.load(a.fixtures)
    store = Store(a.db, cfg.retry_policy)
    store.load_leads(cfg.leads)

    async def go():
        provider = Provider(a.provider)
        try:
            d = Dispatcher(cfg, store, provider, f"http://{a.host}:{a.port}/webhooks/telephony", a.out,
                           worker_id=f"{a.host}:{a.port}")
            await serve(d, a.host, a.port)
        finally:
            await provider.close()

    asyncio.run(go())


if __name__ == "__main__":
    main()
