# encoding: utf-8
import json
from datetime import datetime

from fastapi import HTTPException
from pydantic import BaseModel
from sqlalchemy import select

from dbsession import async_session
from endpoints import sql_db_only
from helper import KeyValueStore
from models.Block import Block
from server import app, htnd_client

MAXHASH_CACHE = (0, 0)

BPS = 5

class BlockHeader(BaseModel):
    hash: str = "e6641454e16cff4f232b899564eeaa6e480b66069d87bee6a2b2476e63fcd887"
    timestamp: int = 1656450648874
    difficulty: float = 1212312312.12
    daaScore: int = 19984482
    blueScore: int = 18483232


class HashrateResponse(BaseModel):
    hashrate: float = 12000132


class MaxHashrateResponse(BaseModel):
    hashrate: float = 12000132
    blockheader: BlockHeader


@app.get("/info/hashrate", response_model=HashrateResponse | str, tags=["Hoosat network info"])
async def get_hashrate(stringOnly: bool = False):
    """
    Returns the current hashrate for Hoosat network in TH/s.
    """

    resp = await htnd_client.request("getBlockDagInfoRequest")
    hashrate = resp["getBlockDagInfoResponse"]["difficulty"] * 2 * BPS
    hashrate_in_th = hashrate / 1_000_000_000_000

    if not stringOnly:
        return {
            "hashrate": hashrate_in_th
        }

    else:
        return f"{hashrate_in_th:.01f}"


@app.get("/info/hashrate/max", response_model=MaxHashrateResponse, tags=["Hoosat network info"])
@sql_db_only
async def get_max_hashrate():
    """
    Returns the block with the highest difficulty in the database and its difficulty * 2 / 10^12.
    That is the hashrate in TH/s for one block per second: unlike /info/hashrate the value is not
    multiplied by the blocks per second.
    """
    maxhash_last_value = json.loads((await KeyValueStore.get("maxhash_last_value")) or "{}")
    maxhash_last_bluescore = int((await KeyValueStore.get("maxhash_last_bluescore")) or 0)

    # A value saved by an earlier version has the timestamp as an ISO string of local time.
    last_header = maxhash_last_value.get("blockheader", {})
    if isinstance(last_header.get("timestamp"), str):
        last_header["timestamp"] = round(datetime.fromisoformat(last_header["timestamp"]).timestamp() * 1000)

    async with async_session() as s:
        block = (await s.execute(select(Block)
                                 .filter(Block.blue_score > maxhash_last_bluescore)
                                 .order_by(Block.difficulty.desc()).limit(1))).scalar()

    # No block since the last call (or none at all): the saved value still holds.
    if block is not None:
        hashrate_new = block.difficulty * 2
        hashrate_old = last_header.get("difficulty", 0) * 2

        await KeyValueStore.set("maxhash_last_bluescore", str(block.blue_score))

        if hashrate_new > hashrate_old:
            maxhash_last_value = {"hashrate": hashrate_new / 1_000_000_000_000,
                                  "blockheader":
                                      {
                                          "hash": block.hash,
                                          "timestamp": round(block.timestamp.timestamp() * 1000),
                                          "difficulty": block.difficulty,
                                          "daaScore": block.daa_score,
                                          "blueScore": block.blue_score
                                      }
                                  }
            await KeyValueStore.set("maxhash_last_value", json.dumps(maxhash_last_value))

    if not maxhash_last_value:
        raise HTTPException(status_code=404, detail="No block in the database yet")

    return maxhash_last_value
