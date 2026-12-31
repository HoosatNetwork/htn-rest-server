# encoding: utf-8
from typing import List

from fastapi import HTTPException
from pydantic import BaseModel

from server import app, htnd_client


class AcceptedTransactionIdsModel(BaseModel):
    acceptingBlockHash: str = "78c1492fa4c88f3ef1c3b14d3bc228a09fdd49c9b224571924b8e256806a495b"
    acceptedTransactionIds: List[str] = ["eb5b16f01d209e036c5b7e2674fb9fd63c4c5b399b1b10d8daef2369c07e676c",
                                         "2f37c0fb935cfcee07cfe2494453a4899f2415fad77dd2cfc058d9109de52e71"]


class VscpResponse(BaseModel):
    removedChainBlockHashes: List[str] = []
    addedChainBlockHashes: List[str] = []
    acceptedTransactionIds: List[AcceptedTransactionIdsModel] = []
    truncated: bool = False


@app.get("/info/get-vscp-from-block", response_model=VscpResponse, tags=["Hoosat network info"])
async def get_virtual_selected_parent_chain_from_block(
        startHash: str,
        includeAcceptedTransactionIds: bool = True):
    """
    GetVirtualSelectedParentChainFromBlockRequestMessage requests the virtual selected parent chain from
    some startHash to this htnd's current virtual.

    A node from HTND 2.19.4 on returns at most 10,000 added chain blocks per request (its
    --rpc-max-chain-blocks) and sets truncated to true when more follow. To read the whole chain,
    ask again with the last hash of addedChainBlockHashes as startHash while truncated is true.
    """
    resp = await htnd_client.request("getVirtualSelectedParentChainFromBlockRequest",
                                       params={
                                           "startHash": startHash,
                                           "includeAcceptedTransactionIds": includeAcceptedTransactionIds
                                       })
    resp = resp["getVirtualSelectedParentChainFromBlockResponse"]

    if resp.get('error'):
        raise HTTPException(400, detail=resp.get('error').get('message'))

    return resp
