# Copyright (c) 2026 Huawei Technologies Co., Ltd.
# All Rights Reserved.
#
# SPDX-License-Identifier: Apache-2.0
#
#    Licensed under the Apache License, Version 2.0 (the "License"); you may
#    not use this file except in compliance with the License. You may obtain
#    a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
#    Unless required by applicable law or agreed to in writing, software
#    distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
#    WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
#    License for the specific language governing permissions and limitations
#    under the License.

"""A2A-T observability module (v3.0 decorator architecture).

Design spec: docs/superpowers/specs/2026-09-11-a2at-observability-sdk-design.md (§5.1).

Structural core: importing this package never imports a2a-sdk — the decorators
wrap a2a objects structurally (guarded getattr/setattr against the inner
handler/transport/queue), and OpenTelemetry imports are lazy inside functions
(see ``_otel_compat``). The public surface below is deliberately minimal — every
export serves an irreplaceable user scenario; the contract is enforced by
``tests/observability/test_public_api.py``.

Internal-only helpers carry a leading underscore in their home modules and are
NOT re-exported here: the W3C traceparent interop converters
(``propagation._span_context_from_traceparent`` /
``_traceparent_from_span_context`` / ``_context_from_traceparent`` — users reach
for ``A2ATSpan(parent_traceparent=...)`` / ``.traceparent`` instead), the facade
wrapper ``sdk_trace._trace_facade``, and the lifecycle hooks
``setup._flush`` / ``setup._shutdown`` (OTel's own atexit shutdown covers the
normal case; ``otel_status`` stays public for diagnostics). Span attribute
constants remain in ``a2a_t.observability.attributes`` for decorator-internal
use and stable span output; they are not part of the public API.
"""

from a2a_t.observability.client.factory import register_client_factory
from a2a_t.observability.client_call import A2ATClientCall, a2at_client_call
from a2a_t.observability.config import A2ATObservabilityConfig
from a2a_t.observability.current_span import A2ATCurrentSpan, current_span
from a2a_t.observability.integration import instrument_httpx, wrap_client
from a2a_t.observability.propagation import (
    TRACEPARENT_HEADER,
    extract_trace_context,
    inject_traceparent,
)
from a2a_t.observability.server.handler_decorator import A2ATRequestHandlerDecorator
from a2a_t.observability.setup import OtelStatus, is_otel_configured, otel_status, setup
from a2a_t.observability.span import A2ATSpan

__all__ = [
    # OTel configuration (§5.1 Exporter-自动配置)
    "setup",
    "is_otel_configured",
    # Status diagnostics (spec E4)
    "otel_status",
    "OtelStatus",
    # Integration (§5.1 Trace-集成)
    "register_client_factory",
    "A2ATRequestHandlerDecorator",
    # Integration helpers (spec A2+D2)
    "wrap_client",
    "instrument_httpx",
    # Current span (§5.1 Trace-执行代码内)
    "current_span",
    "A2ATCurrentSpan",
    # Manual span (§5.1 Trace-手动 span)
    "A2ATSpan",
    # Transport-agnostic client call (spec A1)
    "a2at_client_call",
    "A2ATClientCall",
    # W3C TraceContext propagation
    "inject_traceparent",
    "extract_trace_context",
    "TRACEPARENT_HEADER",
    # Configuration
    "A2ATObservabilityConfig",
]
