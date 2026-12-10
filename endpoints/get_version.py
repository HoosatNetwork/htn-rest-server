# encoding: utf-8
from typing import List

from fastapi.routing import APIRoute
from pydantic import BaseModel

from helper.build_info import BUILD_INFO
from server import app


class VersionResponse(BaseModel):
    version: str = "v1.2.3"
    commit: str = "a9f97b71aa9e1d31de6cd883d25bc056fe682c15"
    endpoints: List[str] = ["GET /info/version", "POST /transactions/search"]


def _served_endpoints() -> List[str]:
    """
    The documented routes of this server, as "METHOD /path". Read from the app, so a route
    which is only loaded on request (VSPC_REQUEST) is listed exactly when it is served.
    """
    return sorted(f"{method} {route.path}"
                  for route in app.routes
                  if isinstance(route, APIRoute) and route.include_in_schema
                  for method in route.methods)


@app.get("/info/version", response_model=VersionResponse, tags=["Hoosat network info"])
async def get_version():
    """
    Returns the version and the git commit this REST server was built from, and the
    endpoints it serves. Version is "tbd" and commit "unknown" when the build did not
    record them.
    """
    return {**BUILD_INFO, "endpoints": _served_endpoints()}
