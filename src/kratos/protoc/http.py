"""protoc-gen-py-http: Python protoc plugin generating typed async Kratos HTTP servers and clients."""

from __future__ import annotations

import re
import sys
from dataclasses import dataclass

from google.protobuf import descriptor_pb2
from google.protobuf.compiler import plugin_pb2

# CRITICAL: register google.api.http (72295728) before parsing CodeGeneratorRequest
from google.api import annotations_pb2, http_pb2

from kratos.encoding.form_codec import json_camel_case

_HTTP_BODY_FULL_NAME = ".google.api.HttpBody"
_CAMEL_TO_SNAKE_1 = re.compile(r"(.)([A-Z][a-z]+)")
_CAMEL_TO_SNAKE_2 = re.compile(r"([a-z0-9])([A-Z])")


def to_snake(name: str) -> str:
    s1 = _CAMEL_TO_SNAKE_1.sub(r"\1_\2", name)
    return _CAMEL_TO_SNAKE_2.sub(r"\1_\2", s1).lower()


def _proto_path_to_module(proto_path: str) -> str:
    base = proto_path[:-6] if proto_path.endswith(".proto") else proto_path
    parts = [p.replace("-", "_") for p in base.split("/")]
    parts[-1] = parts[-1] + "_pb2"
    return ".".join(parts)


def _proto_path_to_http_filename(proto_path: str) -> str:
    base = proto_path[:-6] if proto_path.endswith(".proto") else proto_path
    parts = base.split("/")
    parts[-1] = parts[-1].replace("-", "_") + "_pb2_http.py"
    return "/".join(parts)


def _module_alias(module_path: str) -> str:
    return "_" + module_path.replace(".", "_")


@dataclass
class _FieldInfo:
    name: str
    json_name: str
    field_type: int
    label: int
    type_name: str
    is_map: bool = False

    @property
    def is_singular_message(self) -> bool:
        return (
            self.field_type == descriptor_pb2.FieldDescriptorProto.TYPE_MESSAGE
            and self.label != descriptor_pb2.FieldDescriptorProto.LABEL_REPEATED
            and not self.is_map
        )

    @property
    def is_http_body(self) -> bool:
        return self.is_singular_message and self.type_name == _HTTP_BODY_FULL_NAME


@dataclass
class _MessageInfo:
    full_name: str
    module_path: str
    qual_name: str
    fields_by_name: dict[str, _FieldInfo]
    is_map_entry: bool = False


@dataclass
class _MethodSpec:
    service_type: str
    service_full_name: str
    name: str
    snake_name: str
    binding_index: int
    operation_const: str
    operation_alias: str
    operation_value: str
    request_msg: _MessageInfo
    reply_msg: _MessageInfo
    http_method: str
    path_template: str
    has_vars: bool
    has_body: bool
    body_field: str
    body_query_name: str
    body_http_body: bool
    body_message: bool
    response_body_field: str
    response_body_field_info: _FieldInfo | None
    response_body_http_body: bool
    reply_http_body: bool
    client_streaming: bool
    server_streaming: bool


def _build_type_index(
    files: list[descriptor_pb2.FileDescriptorProto],
) -> dict[str, _MessageInfo]:
    index: dict[str, _MessageInfo] = {}

    def _register_message(
        module_path: str,
        pkg_prefix: str,
        qual_prefix: str,
        msg: descriptor_pb2.DescriptorProto,
    ) -> None:
        full_name = f"{pkg_prefix}.{msg.name}"
        qual_name = f"{qual_prefix}.{msg.name}" if qual_prefix else msg.name
        is_map_entry = bool(msg.HasField("options") and msg.options.map_entry)
        nested_map_entries: set[str] = set()
        for nested in msg.nested_type:
            _register_message(module_path, full_name, qual_name, nested)
            if nested.HasField("options") and nested.options.map_entry:
                nested_map_entries.add(f"{full_name}.{nested.name}")

        fields: dict[str, _FieldInfo] = {}
        for f in msg.field:
            jname = f.json_name or json_camel_case(f.name)
            fields[f.name] = _FieldInfo(
                name=f.name,
                json_name=jname,
                field_type=f.type,
                label=f.label,
                type_name=f.type_name,
                is_map=f.type_name in nested_map_entries,
            )
        index[full_name] = _MessageInfo(
            full_name=full_name,
            module_path=module_path,
            qual_name=qual_name,
            fields_by_name=fields,
            is_map_entry=is_map_entry,
        )

    for f in files:
        mod = _proto_path_to_module(f.name)
        pkg_prefix = f".{f.package}" if f.package else ""
        for msg in f.message_type:
            _register_message(mod, pkg_prefix, "", msg)

    return index


def _parse_params(param_str: str) -> tuple[bool, str]:
    omitempty = True
    omitempty_prefix = ""
    if not param_str:
        return omitempty, omitempty_prefix
    for part in param_str.split(","):
        part = part.strip()
        if not part:
            continue
        if "=" in part:
            k, v = part.split("=", 1)
            k = k.strip()
            v = v.strip()
        else:
            k, v = part, "true"
        if k == "omitempty":
            omitempty = v.lower() not in ("false", "0", "no")
        elif k == "omitempty_prefix":
            omitempty_prefix = v
    return omitempty, omitempty_prefix


def _extract_rule_method_and_path(
    rule: http_pb2.HttpRule,
    service_full_name: str,
    method_name: str,
    omitempty_prefix: str,
) -> tuple[str, str]:
    which = rule.WhichOneof("pattern")
    if which == "get":
        http_method, path = "GET", rule.get
    elif which == "put":
        http_method, path = "PUT", rule.put
    elif which == "post":
        http_method, path = "POST", rule.post
    elif which == "delete":
        http_method, path = "DELETE", rule.delete
    elif which == "patch":
        http_method, path = "PATCH", rule.patch
    elif which == "custom":
        http_method, path = rule.custom.kind.upper(), rule.custom.path
    else:
        http_method, path = "POST", ""

    if not http_method:
        http_method = "POST"
    if not path:
        path = f"{omitempty_prefix}/{service_full_name}/{method_name}"
    return http_method, path


def _build_method_spec(
    *,
    service_type: str,
    service_full_name: str,
    svc_upper: str,
    method_proto: descriptor_pb2.MethodDescriptorProto,
    binding_index: int,
    http_method: str,
    path: str,
    body: str,
    response_body: str,
    type_index: dict[str, _MessageInfo],
) -> _MethodSpec:
    req_msg = type_index[method_proto.input_type]
    rep_msg = type_index[method_proto.output_type]

    has_body = False
    body_field = ""
    body_query_name = ""
    body_http_body = False
    body_message = False
    if body == "*":
        has_body = True
        body_field = "*"
        body_http_body = req_msg.full_name == _HTTP_BODY_FULL_NAME
    elif body:
        fd = req_msg.fields_by_name.get(body)
        if fd is None:
            raise ValueError(
                f"body field {body!r} not found on request message {req_msg.full_name} for {path}"
            )
        has_body = True
        body_field = body
        body_query_name = fd.json_name
        body_http_body = fd.is_http_body
        body_message = fd.is_singular_message

    response_body_field = ""
    response_body_fi: _FieldInfo | None = None
    response_body_http_body = False
    if response_body and response_body != "*":
        rfd = rep_msg.fields_by_name.get(response_body)
        if rfd is None:
            raise ValueError(
                f"response_body field {response_body!r} not found on reply message {rep_msg.full_name} for {path}"
            )
        response_body_field = response_body
        response_body_fi = rfd
        response_body_http_body = rfd.is_http_body

    snake_name = to_snake(method_proto.name)
    op_const = f"OPERATION_{svc_upper}_{snake_name.upper()}"
    op_alias = f"Operation{service_type}{method_proto.name}"
    return _MethodSpec(
        service_type=service_type,
        service_full_name=service_full_name,
        name=method_proto.name,
        snake_name=snake_name,
        binding_index=binding_index,
        operation_const=op_const,
        operation_alias=op_alias,
        operation_value=f"/{service_full_name}/{method_proto.name}",
        request_msg=req_msg,
        reply_msg=rep_msg,
        http_method=http_method,
        path_template=path,
        has_vars="{" in path,
        has_body=has_body,
        body_field=body_field,
        body_query_name=body_query_name,
        body_http_body=body_http_body,
        body_message=body_message,
        response_body_field=response_body_field,
        response_body_field_info=response_body_fi,
        response_body_http_body=response_body_http_body,
        reply_http_body=rep_msg.full_name == _HTTP_BODY_FULL_NAME,
        client_streaming=bool(method_proto.client_streaming),
        server_streaming=bool(method_proto.server_streaming),
    )


def _collect_service_methods(
    file_proto: descriptor_pb2.FileDescriptorProto,
    service_proto: descriptor_pb2.ServiceDescriptorProto,
    type_index: dict[str, _MessageInfo],
    *,
    omitempty: bool,
    omitempty_prefix: str,
) -> tuple[list[_MethodSpec], list[_MethodSpec]]:
    """Return (server_routes, client_methods).

    server_routes includes all additional_bindings plus the primary rule.
    client_methods includes only the primary rule per RPC (matching go-kratos MethodSets).
    """
    pkg = file_proto.package
    service_full_name = f"{pkg}.{service_proto.name}" if pkg else service_proto.name
    svc_upper = to_snake(service_proto.name).upper()
    server_routes: list[_MethodSpec] = []
    client_methods: list[_MethodSpec] = []

    for m in service_proto.method:
        has_http = m.HasField("options") and m.options.HasExtension(annotations_pb2.http)
        if has_http:
            rule = m.options.Extensions[annotations_pb2.http]
            bind_idx = 0
            for bind in rule.additional_bindings:
                b_method, b_path = _extract_rule_method_and_path(
                    bind, service_full_name, m.name, omitempty_prefix
                )
                server_routes.append(
                    _build_method_spec(
                        service_type=service_proto.name,
                        service_full_name=service_full_name,
                        svc_upper=svc_upper,
                        method_proto=m,
                        binding_index=bind_idx,
                        http_method=b_method,
                        path=b_path,
                        body=bind.body,
                        response_body=bind.response_body,
                        type_index=type_index,
                    )
                )
                bind_idx += 1

            p_method, p_path = _extract_rule_method_and_path(
                rule, service_full_name, m.name, omitempty_prefix
            )
            primary_spec = _build_method_spec(
                service_type=service_proto.name,
                service_full_name=service_full_name,
                svc_upper=svc_upper,
                method_proto=m,
                binding_index=bind_idx,
                http_method=p_method,
                path=p_path,
                body=rule.body,
                response_body=rule.response_body,
                type_index=type_index,
            )
            server_routes.append(primary_spec)
            client_methods.append(primary_spec)
        elif not omitempty and not m.client_streaming and not m.server_streaming:
            fallback_path = f"{omitempty_prefix}/{service_full_name}/{m.name}"
            spec = _build_method_spec(
                service_type=service_proto.name,
                service_full_name=service_full_name,
                svc_upper=svc_upper,
                method_proto=m,
                binding_index=0,
                http_method="POST",
                path=fallback_path,
                body="*",
                response_body="",
                type_index=type_index,
            )
            server_routes.append(spec)
            client_methods.append(spec)

    return server_routes, client_methods


def _qual_type(msg: _MessageInfo) -> str:
    return f"{_module_alias(msg.module_path)}.{msg.qual_name}"


def _render_server_section(
    lines: list[str],
    exported: list[str],
    svc_name: str,
    server_routes: list[_MethodSpec],
    client_methods: list[_MethodSpec],
) -> None:
    svc_snake = to_snake(svc_name)
    srv_proto_cls = f"{svc_name}HTTPServer"
    reg_fn = f"register_{svc_snake}_http_server"
    reg_alias = f"Register{svc_name}HTTPServer"
    exported.extend([srv_proto_cls, reg_fn, reg_alias])

    # Server Protocol
    lines.extend(
        [
            "",
            "",
            f"class {srv_proto_cls}(Protocol):",
            f'    """Async Kratos HTTP server interface for {svc_name}."""',
            "",
        ]
    )
    for m in client_methods:
        req_t = _qual_type(m.request_msg)
        rep_t = _qual_type(m.reply_msg)
        if m.client_streaming and m.server_streaming:
            lines.append(
                f"    async def {m.snake_name}(self, stream: http.WebSocketServerStream[{req_t}, {rep_t}]) -> None: ..."
            )
        elif m.client_streaming:
            lines.append(
                f"    async def {m.snake_name}(self, stream: http.WebSocketServerStream[{req_t}, {rep_t}]) -> {rep_t} | None: ..."
            )
        elif m.server_streaming:
            lines.append(
                f"    async def {m.snake_name}(self, req: {req_t}, stream: http.SSEServerStream[{rep_t}]) -> None: ..."
            )
        else:
            lines.append(
                f"    async def {m.snake_name}(self, req: {req_t}) -> {rep_t}: ..."
            )

    # Registration function
    lines.extend(
        [
            "",
            "",
            f"def {reg_fn}(server: http.Server, srv: Any) -> None:",
            f'    """Register {svc_name} HTTP routes onto server."""',
            '    r = server.route("/")',
        ]
    )

    for m in server_routes:
        req_t = _qual_type(m.request_msg)
        handler_name = f"_{svc_snake}_{m.snake_name}_{m.binding_index}_handler"

        lines.append("")
        lines.append(f"    async def {handler_name}(ctx: http.Context) -> None:")
        lines.append(f"        method_fn = _resolve_handler(srv, {m.snake_name!r}, {m.name!r})")

        if m.client_streaming:
            bf_arg = f", body_field={m.body_field!r}" if m.body_message else ""
            lines.extend(
                [
                    f"        stream = await http.new_websocket_server_stream(ctx, {req_t}{bf_arg})",
                    f"        ctx.set_operation({m.operation_const})",
                    "        async def _invoke(_req: Any) -> Any:",
                    "            ret = await method_fn(stream)",
                ]
            )
            if not m.server_streaming:
                lines.extend(
                    [
                        "            if ret is not None and not stream.sent_any:",
                        "                await stream.send_and_close(ret)",
                    ]
                )
            lines.extend(
                [
                    "            return None",
                    "        h = ctx.middleware(_invoke)",
                    "        stream_err: BaseException | None = None",
                    "        try:",
                    "            await h(None)",
                    "        except BaseException as exc:",
                    "            stream_err = exc",
                    "        await stream.close(stream_err)",
                ]
            )
            lines.append(
                f'    r.handle("GET", {m.path_template!r}, {handler_name}, is_streaming=True)'
            )
        elif m.server_streaming:
            lines.append(f"        in_msg = {req_t}()")
            if m.has_body:
                if m.body_field in ("*", ""):
                    lines.append("        await ctx.bind(in_msg)")
                elif m.body_message or m.body_http_body:
                    lines.append(f"        await ctx.bind(in_msg.{m.body_field})")
                else:
                    lines.append(f"        setattr(in_msg, {m.body_field!r}, await ctx.bind(Any))")
            if not m.has_body or m.body_field != "*":
                lines.append("        ctx.bind_query(in_msg)")
            if m.has_vars:
                lines.append("        ctx.bind_vars(in_msg)")
            lines.extend(
                [
                    "        stream = http.new_sse_server_stream(ctx)",
                    f"        ctx.set_operation({m.operation_const})",
                    "        async def _invoke(req: Any) -> Any:",
                    "            if inspect.isasyncgenfunction(method_fn):",
                    "                async for item in method_fn(req):",
                    "                    await stream.send(item)",
                    "            else:",
                    "                await method_fn(req, stream)",
                    "            return None",
                    "        h = ctx.middleware(_invoke)",
                    "        stream_err: BaseException | None = None",
                    "        try:",
                    "            await h(in_msg)",
                    "        except BaseException as exc:",
                    "            stream_err = exc",
                    "        await stream.close(stream_err)",
                ]
            )
            lines.append(
                f"    r.handle({m.http_method!r}, {m.path_template!r}, {handler_name}, is_streaming=True)"
            )
        else:
            lines.append(f"        in_msg = {req_t}()")
            if m.has_body:
                if m.body_field in ("*", ""):
                    lines.append("        await ctx.bind(in_msg)")
                elif m.body_message or m.body_http_body:
                    lines.append(f"        await ctx.bind(in_msg.{m.body_field})")
                else:
                    lines.append(f"        setattr(in_msg, {m.body_field!r}, await ctx.bind(Any))")
            if not m.has_body or m.body_field != "*":
                lines.append("        ctx.bind_query(in_msg)")
            if m.has_vars:
                lines.append("        ctx.bind_vars(in_msg)")
            lines.extend(
                [
                    f"        ctx.set_operation({m.operation_const})",
                    "        async def _invoke(req: Any) -> Any:",
                    "            return await method_fn(req)",
                    "        h = ctx.middleware(_invoke)",
                    "        out = await h(in_msg)",
                ]
            )
            if m.reply_http_body:
                lines.append("        await ctx.blob(200, http.body_content_type(out), out.data)")
            elif m.response_body_http_body:
                lines.append(
                    f"        await ctx.blob(200, http.body_content_type(out.{m.response_body_field}), out.{m.response_body_field}.data)"
                )
            elif m.response_body_field:
                lines.append(f"        await ctx.result(200, out.{m.response_body_field})")
            else:
                lines.append("        await ctx.result(200, out)")
            lines.append(
                f"    r.handle({m.http_method!r}, {m.path_template!r}, {handler_name})"
            )

    lines.extend(["", f"{reg_alias} = {reg_fn}", ""])


def _render_http_file(
    file_proto: descriptor_pb2.FileDescriptorProto,
    services_data: list[tuple[str, list[_MethodSpec], list[_MethodSpec]]],
    type_index: dict[str, _MessageInfo],
) -> str:
    modules_needed: set[str] = set()
    for _, server_routes, client_methods in services_data:
        for m in (*server_routes, *client_methods):
            modules_needed.add(m.request_msg.module_path)
            modules_needed.add(m.reply_msg.module_path)
            if (
                m.response_body_field_info is not None
                and m.response_body_field_info.is_singular_message
                and m.response_body_field_info.type_name in type_index
            ):
                modules_needed.add(type_index[m.response_body_field_info.type_name].module_path)

    lines: list[str] = [
        "# Code generated by protoc-gen-py-http. DO NOT EDIT.",
        f"# source: {file_proto.name}",
        "",
        "from __future__ import annotations",
        "",
        "import inspect",
        "from collections.abc import Mapping, Sequence",
        "from typing import Any, Protocol",
        "",
        "from kratos.transport import http",
    ]
    for mod in sorted(modules_needed):
        lines.append(f"import {mod} as {_module_alias(mod)}")

    lines.extend(
        [
            "",
            "_SUPPORT_PACKAGE_IS_VERSION_3 = http.SUPPORT_PACKAGE_IS_VERSION_3",
            "",
            "",
            "def _resolve_handler(srv: Any, snake_name: str, pascal_name: str) -> Any:",
            "    fn = getattr(srv, snake_name, None)",
            "    if fn is not None:",
            "        return fn",
            "    fn = getattr(srv, pascal_name, None)",
            "    if fn is not None:",
            "        return fn",
            '    raise NotImplementedError(f"{type(srv).__name__} does not implement {snake_name} or {pascal_name}")',
            "",
        ]
    )

    exported: list[str] = []

    for svc_name, server_routes, client_methods in services_data:
        for m in client_methods:
            lines.append(f"{m.operation_const} = {m.operation_value!r}")
            exported.append(m.operation_const)
            if m.operation_alias != m.operation_const:
                lines.append(f"{m.operation_alias} = {m.operation_const}")
                exported.append(m.operation_alias)

        _render_server_section(lines, exported, svc_name, server_routes, client_methods)

        cls_name = f"{svc_name}HTTPClient"
        exported.append(cls_name)
        lines.extend(
            [
                "",
                "",
                f"class {cls_name}:",
                f'    """Async Kratos HTTP client for {svc_name}."""',
                "",
                "    def __init__(self, client: http.Client) -> None:",
                "        self._cc = client",
                "",
            ]
        )

        for m in client_methods:
            req_t = _qual_type(m.request_msg)
            rep_t = _qual_type(m.reply_msg)

            if m.client_streaming:
                lines.extend(
                    [
                        f"    async def {m.snake_name}(",
                        "        self,",
                        "        *opts: http.CallOption,",
                        "        timeout: float | None = None,",
                        "        headers: Mapping[str, str] | None = None,",
                        "        metadata: Mapping[str, str | Sequence[str]] | None = None,",
                        f"    ) -> http.LazyWebSocketClientStream[{req_t}, {rep_t}]:",
                        f"        pattern = {m.path_template!r}",
                        "        call_opts: list[http.CallOption] = [",
                        '            http.Accept("application/protojson"),',
                    ]
                )
                if not m.body_http_body:
                    lines.append('            http.ContentType("application/protojson"),')
                lines.extend(
                    [
                        f"            http.Operation({m.operation_const}),",
                        "            http.PathTemplate(pattern),",
                        "            *opts,",
                        "        ]",
                        "        return http.LazyWebSocketClientStream(",
                        "            self._cc,",
                        "            pattern,",
                        f"            {rep_t},",
                        "            call_opts,",
                        f"            has_body={m.has_body!r},",
                        f"            body_field={m.body_field!r},",
                        f"            body_query_name={m.body_query_name!r},",
                        f"            body_message={m.body_message!r},",
                        f"            body_http_body={m.body_http_body!r},",
                        "            timeout=timeout,",
                        "            headers=headers,",
                        "            metadata=metadata,",
                        "        )",
                        "",
                    ]
                )
            elif m.server_streaming:
                lines.extend(
                    [
                        f"    async def {m.snake_name}(",
                        "        self,",
                        f"        req: {req_t},",
                        "        *opts: http.CallOption,",
                        "        timeout: float | None = None,",
                        "        headers: Mapping[str, str] | None = None,",
                        "        metadata: Mapping[str, str | Sequence[str]] | None = None,",
                        f"    ) -> http.SSEClientStream[{rep_t}]:",
                        f"        pattern = {m.path_template!r}",
                    ]
                )
                if m.has_body:
                    if m.body_field in ("*", ""):
                        lines.append("        path = http.build_path(pattern, req)")
                        body_expr = "req"
                    else:
                        lines.append(
                            f"        path = http.build_path(pattern, req, query_params=True, omit_fields=({m.body_query_name!r},))"
                        )
                        body_expr = f"req.{m.body_field}"
                    ct_expr = (
                        f"http.body_content_type({body_expr})"
                        if m.body_http_body
                        else '"application/protojson"'
                    )
                    lines.extend(
                        [
                            "        call_opts: list[http.CallOption] = [",
                            '            http.Accept("text/event-stream"),',
                            f"            http.ContentType({ct_expr}),",
                            f"            http.Operation({m.operation_const}),",
                            "            http.PathTemplate(pattern),",
                            "            *opts,",
                            "        ]",
                            "        return await self._cc.server_sent_event(",
                            f"            {m.http_method!r},",
                            "            path,",
                            f"            {body_expr},",
                            f"            {rep_t},",
                            "            *call_opts,",
                            "            timeout=timeout,",
                            "            headers=headers,",
                            "            metadata=metadata,",
                            "        )",
                            "",
                        ]
                    )
                else:
                    lines.extend(
                        [
                            "        path = http.build_path(pattern, req, query_params=True)",
                            "        call_opts: list[http.CallOption] = [",
                            '            http.Accept("text/event-stream"),',
                            '            http.ContentType("application/protojson"),',
                            f"            http.Operation({m.operation_const}),",
                            "            http.PathTemplate(pattern),",
                            "            *opts,",
                            "        ]",
                            "        return await self._cc.server_sent_event(",
                            f"            {m.http_method!r},",
                            "            path,",
                            "            None,",
                            f"            {rep_t},",
                            "            *call_opts,",
                            "            timeout=timeout,",
                            "            headers=headers,",
                            "            metadata=metadata,",
                            "        )",
                            "",
                        ]
                    )
            else:
                lines.extend(
                    [
                        f"    async def {m.snake_name}(",
                        "        self,",
                        f"        req: {req_t},",
                        "        *opts: http.CallOption,",
                        "        timeout: float | None = None,",
                        "        headers: Mapping[str, str] | None = None,",
                        "        metadata: Mapping[str, str | Sequence[str]] | None = None,",
                        f"    ) -> {rep_t}:",
                        f"        pattern = {m.path_template!r}",
                    ]
                )
                if m.has_body:
                    if m.body_field in ("*", ""):
                        lines.append("        path = http.build_path(pattern, req)")
                        body_expr = "req"
                    else:
                        lines.append(
                            f"        path = http.build_path(pattern, req, query_params=True, omit_fields=({m.body_query_name!r},))"
                        )
                        body_expr = f"req.{m.body_field}"
                    ct_expr = (
                        f"http.body_content_type({body_expr})"
                        if m.body_http_body
                        else '"application/protojson"'
                    )
                    lines.extend(
                        [
                            "        call_opts: list[http.CallOption] = [",
                            '            http.Accept("application/protojson"),',
                            f"            http.ContentType({ct_expr}),",
                            f"            http.Operation({m.operation_const}),",
                            "            http.PathTemplate(pattern),",
                            "            *opts,",
                            "        ]",
                        ]
                    )
                else:
                    body_expr = "None"
                    lines.extend(
                        [
                            "        path = http.build_path(pattern, req, query_params=True)",
                            "        call_opts: list[http.CallOption] = [",
                            '            http.Accept("application/protojson"),',
                            f"            http.Operation({m.operation_const}),",
                            "            http.PathTemplate(pattern),",
                            "            *opts,",
                            "        ]",
                        ]
                    )

                if m.response_body_field and m.response_body_field_info is not None:
                    rfi = m.response_body_field_info
                    if rfi.is_singular_message and rfi.type_name in type_index:
                        sub_t = _qual_type(type_index[rfi.type_name])
                        lines.extend(
                            [
                                "        sub = await self._cc.invoke(",
                                f"            {m.http_method!r},",
                                "            path,",
                                f"            {body_expr},",
                                f"            {sub_t},",
                                "            *call_opts,",
                                "            timeout=timeout,",
                                "            headers=headers,",
                                "            metadata=metadata,",
                                "        )",
                                f"        out = {rep_t}()",
                                f"        out.{m.response_body_field}.CopyFrom(sub)",
                                "        return out",
                                "",
                            ]
                        )
                    else:
                        lines.extend(
                            [
                                "        sub: Any = await self._cc.invoke(",
                                f"            {m.http_method!r},",
                                "            path,",
                                f"            {body_expr},",
                                "            Any,",
                                "            *call_opts,",
                                "            timeout=timeout,",
                                "            headers=headers,",
                                "            metadata=metadata,",
                                "        )",
                                f"        out = {rep_t}()",
                            ]
                        )
                        if rfi.label == descriptor_pb2.FieldDescriptorProto.LABEL_REPEATED:
                            lines.append(f"        out.{m.response_body_field}.extend(sub)")
                        else:
                            lines.append(f"        setattr(out, {m.response_body_field!r}, sub)")
                        lines.extend(["        return out", ""])
                else:
                    lines.extend(
                        [
                            "        return await self._cc.invoke(",
                            f"            {m.http_method!r},",
                            "            path,",
                            f"            {body_expr},",
                            f"            {rep_t},",
                            "            *call_opts,",
                            "            timeout=timeout,",
                            "            headers=headers,",
                            "            metadata=metadata,",
                            "        )",
                            "",
                        ]
                    )

            if m.name != m.snake_name:
                lines.append(f"    {m.name} = {m.snake_name}")
                lines.append("")

    lines.append("__all__ = [")
    for name in exported:
        lines.append(f"    {name!r},")
    lines.append("]")
    lines.append("")
    return "\n".join(lines)


def generate_response(request: plugin_pb2.CodeGeneratorRequest) -> plugin_pb2.CodeGeneratorResponse:
    """Process a CodeGeneratorRequest and build a CodeGeneratorResponse."""
    response = plugin_pb2.CodeGeneratorResponse()
    response.supported_features = plugin_pb2.CodeGeneratorResponse.FEATURE_PROTO3_OPTIONAL

    omitempty, omitempty_prefix = _parse_params(request.parameter)
    type_index = _build_type_index(list(request.proto_file))
    targets = set(request.file_to_generate)

    for file_proto in request.proto_file:
        if file_proto.name not in targets or not file_proto.service:
            continue
        services_data: list[tuple[str, list[_MethodSpec], list[_MethodSpec]]] = []
        for svc in file_proto.service:
            server_routes, client_methods = _collect_service_methods(
                file_proto,
                svc,
                type_index,
                omitempty=omitempty,
                omitempty_prefix=omitempty_prefix,
            )
            if server_routes or client_methods:
                services_data.append((svc.name, server_routes, client_methods))
        if not services_data:
            continue

        out = response.file.add()
        out.name = _proto_path_to_http_filename(file_proto.name)
        out.content = _render_http_file(file_proto, services_data, type_index)

    return response


def main() -> None:
    data = sys.stdin.buffer.read()
    request = plugin_pb2.CodeGeneratorRequest.FromString(data)
    response = generate_response(request)
    sys.stdout.buffer.write(response.SerializeToString())


if __name__ == "__main__":
    main()
