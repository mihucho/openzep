"""Run the OpenZep graph HTTP contract against a disposable test graph."""

import argparse
import json
import math
import os
import re
import sys
import time
import traceback
import uuid
from functools import partial
from http import HTTPStatus
from typing import Optional

import httpx
from pydantic import Field
from zep_cloud import EntityEdgeSourceTarget, EpisodeData
from zep_cloud.client import Zep
from zep_cloud.external_clients.ontology import EdgeModel, EntityModel, EntityText

DEFAULT_URL = "http://127.0.0.1:8000/api/v2"
DEFAULT_TIMEOUT = 180
HTTP_TIMEOUT = 30
POLL_INTERVAL = 2
PAGE_SIZE = 1
SEARCH_LIMIT = 10
EDGE_FIELDS = "uuid_ fact name source_node_uuid target_node_uuid created_at source_description"
NODE_FIELDS = "uuid_ name summary labels created_at"
STEPS = (
    "创建图", "设置本体", "单条写入", "批量写入", "轮询 episode",
    "搜索边", "搜索节点", "搜索 episode", "写入三元组",
    "节点和边分页", "读取节点和关联边", "维护边和节点", "清理测试图",
)

def _parse_args():
    parser = argparse.ArgumentParser(description="运行 OpenZep 真实 HTTP 契约测试")
    parser.add_argument("--base-url", default=DEFAULT_URL, help=f"API 根地址，默认 {DEFAULT_URL}")
    parser.add_argument("--api-key", help="优先于 OPENZEP_API_KEY 和 ZEP_API_KEY")
    parser.add_argument("--graph-id", help="未使用的测试图 ID，默认随机生成")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help="episode 轮询总秒数")
    parser.add_argument("--keep-graph", action="store_true", help="保留测试图供排查")
    parser.add_argument("--verbose", action="store_true", help="打印 HTTP 方法、路径和状态")
    args = parser.parse_args()
    if args.api_key is None:
        args.api_key = os.getenv("OPENZEP_API_KEY") or os.getenv("ZEP_API_KEY", "")
    if not args.api_key.strip():
        parser.error("请通过 --api-key、OPENZEP_API_KEY 或 ZEP_API_KEY 设置非空密钥。")
    if not re.fullmatch(r"[!-~]+", args.api_key):
        parser.error("API Key 必须由可打印 ASCII 字符组成，且不能包含空白。")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--timeout 必须是有限正数。")
    if args.graph_id is not None and not re.fullmatch(r"[A-Za-z0-9_-]+", args.graph_id):
        parser.error("--graph-id 只能包含字母、数字、下划线和连字符。")
    _validate_url(parser, args)
    return args
def _validate_url(parser, args):
    try:
        url = httpx.URL(args.base_url)
    except httpx.InvalidURL:
        parser.error("--base-url 不是有效 URL。")
    if url.scheme not in {"http", "https"} or not url.host:
        parser.error("--base-url 必须是带主机名的 HTTP(S) 地址。")
    if url.userinfo or url.query or url.fragment:
        parser.error("--base-url 不能包含用户凭据、查询参数或片段。")
    args.base_url = str(url).rstrip("/")

def _show(value):
    print(json.dumps(value, ensure_ascii=False, default=str), flush=True)
def _fields(model, names):
    return {name: getattr(model, name, None) for name in names.split()}

def _trace_http(response, *, args):
    request = response.request
    path = request.url.path
    if args.verbose:
        print(f"{request.method} {path} -> {response.status_code}", flush=True)
    if request.method == "PUT" and path.endswith("/entity-types") and response.status_code != HTTPStatus.OK:
        response.read()
        print(response.text.replace(args.api_key, "[REDACTED]"), flush=True)
        raise AssertionError(f"PUT {path} 预期 HTTP 200，实际 {response.status_code}")

def _check(condition, message):
    if not condition:
        raise AssertionError(message)

def _create(client, http, args):
    # OpenZep 隐式创建图，先检查自定义 ID，避免清理用户已有数据。
    if args.graph_id is not None:
        response = http.get(f"{args.base_url}/graph/{args.graph_id}/statistics")
        response.raise_for_status()
        counts = response.json()
        _check(
            not any(counts[name] for name in ("node_count", "edge_count", "episode_count")),
            "指定图已有数据，请使用新的 --graph-id。",
        )
    graph = client.graph.create(
        graph_id=args.test_graph_id, name="HTTP contract test", description="zep-cloud 3.13.0",
    )
    _check(graph.graph_id == args.test_graph_id, "创建图返回的 graph_id 不匹配")
    _show({"graph_id": graph.graph_id})

def _set_ontology(graph, graph_id):
    # 按 ZKEY 的动态模型构造方式生成实体和关系的 SDK 请求。
    person = type("Person", (EntityModel,), {
        "__doc__": "Person entity", "__annotations__": {"age": Optional[EntityText]},
        "age": Field(description="age", default=None),
    })
    org = type("Organization", (EntityModel,), {
        "__doc__": "Organization entity", "__annotations__": {"industry": Optional[EntityText]},
        "industry": Field(description="industry", default=None),
    })
    works_at = type("WorksAt", (EdgeModel,), {
        "__doc__": "employment relation", "__annotations__": {"role": Optional[str]},
        "role": Field(description="role", default=None),
    })
    graph.set_ontology(
        graph_ids=[graph_id],
        entities={"Person": person, "Organization": org},
        edges={"WORKS_AT": (works_at, [EntityEdgeSourceTarget(source="Person", target="Organization")])},
    )

def _submit(graph, graph_id, batch):
    if batch:
        episodes = graph.add_batch(
            graph_id=graph_id, episodes=[EpisodeData(data="Carol works at Beta.", type="text")],
        )
    else:
        episodes = [graph.add(
            graph_id=graph_id, type="text", data="Alice works at Acme. Bob manages Alice.",
            source_description="http-contract-test",
        )]
    ids = [episode.uuid_ for episode in episodes]
    _show({"episode_uuids": ids})
    _check(ids and all(ids), "缺少 episode UUID")
    return ids

def _poll(episode_api, ids, timeout):
    pending = dict.fromkeys(ids)
    deadline = time.monotonic() + timeout
    while pending and time.monotonic() < deadline:
        # 交替查询两次写入的结果，所有 episode 共用同一个超时预算。
        for episode_id in tuple(pending):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                episode = episode_api.get(
                    uuid_=episode_id,
                    request_options={"timeout_in_seconds": min(HTTP_TIMEOUT, remaining), "max_retries": 0},
                )
            except httpx.TimeoutException:
                _show({"last_episode_states": pending})
                raise
            state = _fields(episode, "uuid_ processed error status")
            pending[episode_id] = state
            _show(state)
            status = str(state["status"]).lower()
            _check(
                not state["error"] and status not in {"failed", "cancelled", "canceled"},
                f"episode 处理失败或取消: {state!r}",
            )
            if state["processed"] is True:
                del pending[episode_id]
        if pending:
            time.sleep(max(0, min(POLL_INTERVAL, deadline - time.monotonic())))
    _check(not pending, f"episode 轮询超过 {timeout:g} 秒，最后状态及 error: {pending!r}")

def _search(graph, graph_id, scope):
    response = graph.search(
        graph_id=graph_id, query="Alice", limit=SEARCH_LIMIT, scope=scope, reranker="cross_encoder",
    )
    items = getattr(response, scope)
    names = {"edges": EDGE_FIELDS, "nodes": NODE_FIELDS, "episodes": "uuid_"}[scope]
    _show({scope: [_fields(item, names) for item in items or []], "count": len(items or [])})
    _check(items, f"response.{scope} 为空")

def _triple(graph, graph_id):
    response = graph.add_fact_triple(
        graph_id=graph_id, fact="Alice mentors Carol", fact_name="MENTORS",
        source_node_name="Alice", target_node_name="Carol",
    )
    ids = {name: getattr(response, name).uuid_ for name in ("edge", "source_node", "target_node")}
    _show(ids)
    _check(all(ids.values()), "三元组返回缺少 UUID")

def _page_uuid(items):
    _check(len(items) == PAGE_SIZE and items[-1].uuid_, "分页未返回一条带 UUID 的记录")
    return items[-1].uuid_
def _paginate(api, graph_id):
    first = _page_uuid(api.get_by_graph_id(graph_id, limit=PAGE_SIZE))
    second = _page_uuid(api.get_by_graph_id(graph_id, limit=PAGE_SIZE, uuid_cursor=first))
    _show({"uuid_cursor": first, "next_uuid": second})
    _check(first != second, "游标未返回下一条记录")
    return first

def _paginate_graph(graph, graph_id):
    return _paginate(graph.node, graph_id), _paginate(graph.edge, graph_id)
def _read_node(node, node_id):
    item = node.get(uuid_=node_id)
    _show(_fields(item, NODE_FIELDS))
    _check(item.uuid_ == node_id, "读取节点返回的 UUID 不匹配")
    _show([_fields(edge, EDGE_FIELDS) for edge in node.get_edges(node_uuid=node_id)])

def _maintain(graph, http, page_ids):
    node_id, edge_id = page_ids
    url = f"graph/node/{node_id}"
    _show({"edge_uuid": edge_id, "result": graph.edge.delete(uuid_=edge_id)})
    summary = "patched-by-contract-test"
    patched = http.patch(url, json={"summary": summary})
    patched.raise_for_status()
    body = patched.json()
    _show(body)
    _check(patched.status_code == 200 and body.get("summary") == summary, "PATCH 未返回更新后的节点")
    deleted = http.delete(url)
    deleted.raise_for_status()
    _show({"node_uuid": node_id, "result": deleted.json()})
    _check(deleted.status_code == 200, f"DELETE 节点预期 HTTP 200，实际 {deleted.status_code}")

def _delete(graph, graph_id):
    result = graph.delete(graph_id=graph_id)
    _show(result)
    _check(result.deleted is True, "服务未确认删除测试图")

def _step(number, action, args):
    label = f"{number:02d} {STEPS[number - 1]}"
    print(f"\n[{label}]", flush=True)
    started = time.monotonic()
    try:
        action()
    except Exception:
        print(f"FAIL {label} ({time.monotonic() - started:.2f}s)", flush=True)
        print(traceback.format_exc().replace(args.api_key, "[REDACTED]"), end="", flush=True)
        return False
    print(f"PASS {label} ({time.monotonic() - started:.2f}s)", flush=True)
    return True

def _exercise(graph, http, args):
    graph_id = args.test_graph_id
    episode_ids = []
    page_ids = None
    def submit(batch):
        episode_ids.extend(_submit(graph, graph_id, batch))
    def paginate():
        nonlocal page_ids
        page_ids = _paginate_graph(graph, graph_id)
    actions = (
        lambda: _set_ontology(graph, graph_id),
        lambda: submit(False),
        lambda: submit(True),
        lambda: _poll(graph.episode, episode_ids, args.timeout),
        lambda: _search(graph, graph_id, "edges"),
        lambda: _search(graph, graph_id, "nodes"),
        lambda: _search(graph, graph_id, "episodes"),
        lambda: _triple(graph, graph_id),
        paginate,
        lambda: _read_node(graph.node, page_ids[0]),
        lambda: _maintain(graph, http, page_ids),
    )
    for number, action in enumerate(actions, start=2):
        if not _step(number, action, args):
            for skipped in range(number + 1, len(STEPS)):
                print(f"SKIP {skipped:02d} {STEPS[skipped - 1]}（前置步骤失败）")
            return number - 2
    return len(actions)

def main():
    """解析命令行、运行真实请求、输出各步结果并返回进程退出码。"""
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")
    args = _parse_args()
    args.test_graph_id = args.graph_id or f"codex_http_{uuid.uuid4().hex}"
    print(f"graph_id={args.test_graph_id}", flush=True)
    started = time.monotonic()
    passed = 0
    hooks = {"response": [partial(_trace_http, args=args)]}
    with httpx.Client(
        base_url=args.base_url, headers={"Authorization": f"Api-Key {args.api_key}"},
        event_hooks=hooks, timeout=HTTP_TIMEOUT,
    ) as http:
        client = Zep(base_url=args.base_url, api_key=args.api_key, httpx_client=http, timeout=HTTP_TIMEOUT)
        created = _step(1, lambda: _create(client, http, args), args)
        try:
            if created:
                passed = 1 + _exercise(client.graph, http, args)
            else:
                for skipped, name in enumerate(STEPS[1:-1], start=2):
                    print(f"SKIP {skipped:02d} {name}（创建图失败）")
        finally:
            if created and not args.keep_graph:
                passed += _step(len(STEPS), lambda: _delete(client.graph, args.test_graph_id), args)
            else:
                reason = "--keep-graph" if args.keep_graph else "创建图失败"
                print(f"SKIP {len(STEPS):02d} {STEPS[-1]}（{reason}）")
    total = len(STEPS) - int(args.keep_graph)
    print(f"总计 {passed}/{total} PASS，耗时 {time.monotonic() - started:.2f}s")
    return int(passed != total)

if __name__ == "__main__":
    sys.exit(main())
