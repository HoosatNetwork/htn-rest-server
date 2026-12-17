# encoding: utf-8
from typing import List, Dict
from fastapi import HTTPException
from pydantic import BaseModel

from server import app, htnd_client


class htndMempoolEntriesResponse(BaseModel):
    entries: List[Dict] = []
    error: str = ""


@app.get("/info/mempoolentries", response_model=htndMempoolEntriesResponse, tags=["Hoosat Network info"])
async def get_mempool_entries(
        IncludeOrphanPool: bool = False,
        FilterTransactionPool: bool = False):
    """
    Get  current mempool entries for hoosat network.
    """
    resp = await htnd_client.request("getMempoolEntriesRequest",
                                     params={
                                         "includeOrphanPool": IncludeOrphanPool,
                                         "filterTransactionPool": FilterTransactionPool
                                     })

    entries_resp = resp["getMempoolEntriesResponse"]
    if entries_resp.get('error'):
        raise HTTPException(400, detail=entries_resp['error'].get('message'))
    return {"entries": entries_resp.get("entries", [])}
