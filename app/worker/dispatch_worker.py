import asyncio
import logging
import uuid

from sqlalchemy import update

from app.core.config import get_settings
from app.db.models import Rider
from app.db.redis_store import RedisStore, create_redis_client
from app.db.session import close_db, get_session_factory, init_db
from app.services.dispatch import create_offer_for_order, expire_overdue_offers

logger = logging.getLogger("tomato.worker")


class DispatchWorker:
    """Async queue-driven dispatch worker, offer timeout reaper, and offline rider sweeper.

    Strictly decoupled from HTTP request handlers: orders become dispatchable by pushing
    their ID onto Redis `dispatch:queue`. This worker consumes the queue asynchronously.
    """

    def __init__(self, redis_store: RedisStore) -> None:
        self.redis_store = redis_store
        self.settings = get_settings()
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task] = []

    def stop(self) -> None:
        self._stop_event.set()

    async def start_background_tasks(self) -> list[asyncio.Task]:
        self._stop_event.clear()
        concurrency = max(1, self.settings.dispatch_worker_concurrency)
        self._tasks = [
            asyncio.create_task(self._consume_queue_loop(i), name=f"dispatch-queue-consumer-{i}")
            for i in range(concurrency)
        ]
        self._tasks.extend(
            [
                asyncio.create_task(self._reaper_loop(), name="offer-timeout-reaper"),
                asyncio.create_task(self._offline_sweeper_loop(), name="rider-offline-sweeper"),
            ]
        )
        return self._tasks

    async def stop_background_tasks(self) -> None:
        self.stop()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []

    async def _consume_queue_loop(self, worker_idx: int = 0) -> None:
        session_factory = get_session_factory()
        logger.info("Dispatch queue consumer #%d started", worker_idx)
        while not self._stop_event.is_set():
            try:
                job = await self.redis_store.pop_dispatch_job(timeout_seconds=1)
                if not job:
                    continue
                order_id_raw = job.get("order_id")
                if not order_id_raw:
                    continue
                order_id = uuid.UUID(str(order_id_raw))
                async with session_factory() as session:
                    offer = await create_offer_for_order(order_id, session, self.redis_store)
                    if offer is not None:
                        logger.debug(
                            "Created offer %s for order %s -> rider %s (attempt=%s)",
                            offer.id,
                            order_id,
                            offer.rider_id,
                            offer.attempt,
                        )
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error processing dispatch queue job")
                await asyncio.sleep(0.25)

    async def _reaper_loop(self) -> None:
        session_factory = get_session_factory()
        interval = max(0.5, self.settings.dispatch_reaper_interval_seconds)
        logger.info("Offer timeout reaper started (interval=%.1fs)", interval)
        while not self._stop_event.is_set():
            try:
                await self.redis_store.promote_due_retries()
                async with session_factory() as session:
                    expired_count = await expire_overdue_offers(session, self.redis_store)
                    if expired_count:
                        logger.info("Expired %d overdue offer(s) and enqueued redispatch", expired_count)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in offer timeout reaper loop")
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass

    async def _offline_sweeper_loop(self) -> None:
        session_factory = get_session_factory()
        logger.info(
            "Rider offline sweeper started (offline_after=%ds)",
            self.settings.rider_offline_after_seconds,
        )
        while not self._stop_event.is_set():
            try:
                stale_ids = await self.redis_store.sweep_offline_riders()
                if stale_ids:
                    stale_uuids = []
                    for sid in stale_ids:
                        try:
                            stale_uuids.append(uuid.UUID(sid))
                        except ValueError:
                            pass
                    if stale_uuids:
                        async with session_factory() as session:
                            await session.execute(
                                update(Rider)
                                .where(Rider.id.in_(stale_uuids))
                                .values(is_online=False)
                            )
                            await session.commit()
                    logger.info("Marked %d silent rider(s) offline", len(stale_ids))
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Error in offline rider sweeper loop")
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                pass


async def run_standalone_worker() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    await init_db()
    redis_client = create_redis_client()
    redis_store = RedisStore(redis_client)
    worker = DispatchWorker(redis_store)
    tasks = await worker.start_background_tasks()
    try:
        await asyncio.gather(*tasks)
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
    finally:
        await worker.stop_background_tasks()
        await redis_client.aclose()
        await close_db()


if __name__ == "__main__":
    asyncio.run(run_standalone_worker())
