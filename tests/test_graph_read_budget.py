import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, call

import pytest
from graphiti_core.driver.driver import GraphProvider

from config import settings
from engine.read_budget import read_budget
from routers import facts, graph, memory, messages, sessions


@pytest.mark.parametrize("provider", [GraphProvider.NEO4J, GraphProvider.FALKORDB])
def test_statistics_counts_on_driver(monkeypatch, provider):
    results = [[{"c": count}] for count in (7, 3, 0)]
    driver = SimpleNamespace(provider=provider, execute_query=AsyncMock(side_effect=[
        SimpleNamespace(records=records) if provider == GraphProvider.NEO4J
        else (records, None, None) for records in results
    ]))
    monkeypatch.setattr(graph, "get_graphiti", lambda _: SimpleNamespace(driver=driver))

    result = asyncio.run(graph.get_graph_statistics("g", None))

    assert (result.node_count, result.edge_count, result.episode_count) == (7, 3, 0)
    params = {"params": {"graph_id": "g"}} if provider == GraphProvider.NEO4J else {"graph_id": "g"}
    assert driver.execute_query.await_args_list == [
        call("MATCH (n:Entity {group_id: $graph_id}) RETURN count(n) AS c", **params),
        call("MATCH ()-[e:RELATES_TO {group_id: $graph_id}]->() RETURN count(e) AS c", **params),
        call("MATCH (e:Episodic {group_id: $graph_id}) RETURN count(e) AS c", **params),
    ]


def test_read_budget_is_reused_only_within_the_same_loop():
    async def get_budget():
        budget = read_budget()
        assert read_budget() is budget
        return budget

    assert asyncio.run(get_budget()) is not asyncio.run(get_budget())


def test_episode_lookup_waits_for_driver_query_to_release_budget(monkeypatch):
    monkeypatch.setattr(settings, "graph_max_concurrent_reads", 1)
    lookup = AsyncMock(return_value=SimpleNamespace(uuid="real", name="", content=""))
    monkeypatch.setattr(graph.EpisodicNode, "get_by_uuid", lookup)

    async def exercise_budget():
        started = asyncio.Event()
        release = asyncio.Event()

        async def execute_query(query):
            started.set()
            await release.wait()
            return ([], None, None)

        driver = SimpleNamespace(execute_query=execute_query)
        graphiti = SimpleNamespace(driver=driver)
        query = asyncio.create_task(graph._query_graph_records(driver, "RETURN 1"))
        await asyncio.wait_for(started.wait(), timeout=1)
        episode = asyncio.create_task(
            graph._stored_episode_response("real", graphiti, graph.datetime.now(graph.timezone.utc))
        )
        await asyncio.sleep(0)
        lookup.assert_not_awaited()
        release.set()
        await query
        assert (await episode).uuid == "real"

    asyncio.run(exercise_budget())


def test_graph_session_memory_messages_and_facts_share_one_read_slot(monkeypatch):
    monkeypatch.setattr(settings, "graph_max_concurrent_reads", 1)

    async def exercise_budget():
        names = ("graph", "sessions", "memory", "messages", "facts")
        started = {name: asyncio.Event() for name in names}
        release = {name: asyncio.Event() for name in names}
        sqlite_done = {name: asyncio.Event() for name in names[1:]}

        async def run_graph_call(name, result):
            started[name].set()
            await release[name].wait()
            return result

        async def search(*, query, **kwargs):
            return await run_graph_call(query, [])

        async def assemble(**kwargs):
            result = SimpleNamespace(context="", user_summary="", facts=[])
            return await run_graph_call("memory", result)

        async def retrieve_episodes(**kwargs):
            return await run_graph_call("messages", [])

        async def get_fact_by_uuid(graphiti, fact_uuid):
            return await run_graph_call("facts", {"uuid": fact_uuid, "fact": "text"})

        def database(name, method, result):
            async def fetch():
                sqlite_done[name].set()
                return result

            cursor = SimpleNamespace(**{method: fetch})
            return SimpleNamespace(execute=AsyncMock(return_value=cursor))

        graphiti = SimpleNamespace(
            driver=SimpleNamespace(), search=search, retrieve_episodes=retrieve_episodes
        )
        for router in (graph, sessions, memory, messages, facts):
            monkeypatch.setattr(router, "get_graphiti", lambda _: graphiti)
        monkeypatch.setattr(memory, "assemble_context_block", assemble)
        monkeypatch.setattr(facts, "get_fact_by_uuid", get_fact_by_uuid)
        row = {"session_id": "g", "user_id": "u"}

        async with asyncio.timeout(2), asyncio.TaskGroup() as tasks:
            tasks.create_task(graph.graph_search(graph.GraphSearchRequest(query="graph"), None))
            await started["graph"].wait()
            tasks.create_task(sessions.search_sessions(
                {"text": "sessions", "session_ids": ["g"]},
                None,
                db=database("sessions", "fetchall", [row]),
            ))
            await sqlite_done["sessions"].wait()
            tasks.create_task(memory.get_memory("g", None, db=database("memory", "fetchone", row)))
            await sqlite_done["memory"].wait()
            tasks.create_task(messages.get_messages(
                "g", None, db=database("messages", "fetchone", row)
            ))
            await sqlite_done["messages"].wait()
            tasks.create_task(facts.get_fact("fact", None))
            await asyncio.sleep(0)

            for index, name in enumerate(names):
                await started[name].wait()
                assert not any(started[later].is_set() for later in names[index + 1:])
                release[name].set()

    asyncio.run(exercise_budget())
