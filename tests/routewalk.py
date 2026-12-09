"""Every route an app actually serves, with included routers expanded.

FastAPI 0.13x+ no longer copies an included router's routes into `app.routes`:
each `include_router` leaves ONE opaque entry there, and the routes behind it
are resolved lazily. A test that walks `app.routes` therefore sees only the
routes declared on the app itself -- here, /healthz and /metrics -- and every
check built on that walk goes quiet rather than red. That is how this module
came to exist: the README route sweep found two routes instead of forty.

`fastapi.routing.iter_route_contexts` is FastAPI's own expansion, the one its
OpenAPI generator uses. Each context carries the effective path and methods,
`original_route` (the declared route object, so a route-class check still has
something to inspect), and `dependant`, which is the object called at request
time -- stub THAT to stand in for a handler. Contexts are rebuilt on each walk
but share the cached dependant, so a stub set through one walk reaches the
request.
"""

from __future__ import annotations

from fastapi.routing import iter_route_contexts


def served_routes(app):
    """Every route context the app serves, in match order."""
    return list(iter_route_contexts(app.routes))
