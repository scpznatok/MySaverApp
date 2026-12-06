import asyncio
from pathlib import Path

import pytest

from mysaver.model import Request, Subscriber, TelegramFile
from mysaver.store import Store


@pytest.fixture
async def store(tmp_path: Path):
    db = await Store.open(tmp_path / "test.sqlite3")
    try:
        yield db
    finally:
        await db.close()


async def test_concurrent_requests_share_one_job_and_deliver_individually(store: Store):
    req = Request("youtube", "https://www.youtube.com/watch?v=abcdefghijk", "mp3")
    subscribers = [Subscriber(1, 1, 2), Subscriber(2, 2, 2)]
    first, second = await asyncio.gather(*(store.enqueue(req, sub) for sub in subscribers))
    assert first.id == second.id
    assert await store.claim(()) == first
    assert await store.claim(()) is None
    delivered = []
    while sub := await store.next_delivery(first.id):
        delivered.append(sub)
        await store.delivered(sub, True)
    assert set(delivered) == set(subscribers)
    assert (await store.enqueue(req, Subscriber(1, 1, 3))).id != first.id


async def test_cancel_only_own_request_and_stop_orphaned_job(store: Store):
    req = Request("youtube", "source", "mp3")
    first = Subscriber(5, 1, 10)
    second = Subscriber(5, 2, 11)
    job = await store.enqueue(req, first)
    await store.enqueue(req, second)
    assert await store.cancel(Subscriber(5, 2, 10)) is None
    assert await store.cancel(first) == (job.id, False)
    assert await store.cancel(second) == (job.id, True)
    assert await store.claim(()) is None


async def test_recovery_does_not_replay_uncertain_delivery(store: Store):
    req = Request("youtube", "source", "mp3")
    received = Subscriber(5, 1, 10)
    pending = Subscriber(5, 2, 11)
    job = await store.enqueue(req, received)
    await store.enqueue(req, pending)
    await store.claim(())
    assert await store.next_delivery(job.id) == received
    assert await store.recover() == [received]
    assert await store.claim(()) == job
    assert await store.next_delivery(job.id) == pending


async def test_file_id_ttl_and_scope(store: Store):
    public = Request("instagram", "source", "photos")
    private = Request("local", "new", "mp3", scope="1", unique_file="identity")
    another = Request("local", "old", "mp3", scope="2", unique_file="identity")
    assert private.key() != another.key()
    assert private.key() == Request("local", "old", "mp3", scope="1", unique_file="identity").key()
    files = (TelegramFile("file", "document", "a.jpg"),)
    await store.set_cache(public.key(), files, 10)
    assert await store.get_cache(public.key()) == files
    await store.set_cache(public.key(), files, 0)
    assert not await store.get_cache(public.key())


async def test_platform_and_group_controls(store: Store):
    assert not await store.disabled("youtube")
    await store.set_disabled("youtube", True)
    await store.set_disabled("youtube", True)
    assert await store.disabled("youtube")
    await store.set_disabled("youtube", False)
    assert not await store.disabled("youtube")
    assert not await store.auto_enabled(-55)
    assert await store.toggle_auto(-55)
    assert await store.auto_enabled(-55)
    assert not await store.toggle_auto(-55)


async def test_recognition_limits_are_atomic(store: Store):
    own = await asyncio.gather(*(store.reserve_recognition(1) for _ in range(8)))
    assert own.count(True) == 3
    shared = await asyncio.gather(*(store.reserve_recognition(user) for user in range(2, 12)))
    assert shared.count(True) == 7


async def test_admin_snapshot_counts_deliveries_separately_from_deduplicated_jobs(store: Store):
    request = Request("youtube", "source", "mp3")
    first, second = Subscriber(1, 1, 10), Subscriber(2, 2, 20)
    job = await store.enqueue(request, first)
    await store.enqueue(request, second)

    queue, cache, groups, recognition = await store.runtime_stats()
    assert [(row["state"], row["n"]) for row in queue] == [("queued", 1)]
    assert (cache, groups, recognition) == (0, 0, 0)
    assert await store.claim(()) == job
    assert await store.next_delivery(job.id) == first
    await store.delivered(first, True)
    assert await store.next_delivery(job.id) == second
    await store.delivered(second, False)
    assert await store.next_delivery(job.id) is None

    deliveries, sources = await store.activity(1)
    assert {row["state"]: row["n"] for row in deliveries} == {"done": 1, "failed": 1}
    assert [(row["platform"], row["n"]) for row in sources] == [("youtube", 1)]
    assert not (await store.runtime_stats())[0]
