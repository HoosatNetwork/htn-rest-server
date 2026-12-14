# encoding: utf-8

from enum import Enum
from typing import List

from fastapi import Path, HTTPException, Query, Response
from pydantic import BaseModel, parse_obj_as
from sqlalchemy import Integer
from sqlalchemy.future import select
from sqlalchemy.orm import defer

from dbsession import async_session
from endpoints import filter_fields, sql_db_only
from models.Block import Block
from models.Transaction import Transaction, TransactionOutput, TransactionInput
from server import app

DESC_RESOLVE_PARAM = "Use this parameter if you want to fetch the TransactionInput previous outpoint details." \
                     " Light fetches only the address and amount. Full fetches the whole TransactionOutput and " \
                     "adds it into each TxInput."

DESC_SIGNATURE_SCRIPTS_PARAM = "Set this to false to leave the signature_script out of every TransactionInput. " \
                               "A list of transactions needs the inputs but seldom their signature scripts, " \
                               "which are several kilobytes each for ML-DSA inputs."


def _unique_by_index(rows, prefer_key=None):
    """Keep one row per (transaction_id, index). Prefer the row that has data."""
    best = {}
    for r in rows:
        key = (r.transaction_id, r.index)
        if key not in best:
            best[key] = r
            continue
        if prefer_key is not None:
            current = getattr(best[key], prefer_key, None)
            new = getattr(r, prefer_key, None)
            if (current is None or current == "") and (new is not None and new != ""):
                best[key] = r
    return list(best.values())


def _inputs_without_signature_script(rows):
    """
    Builds TxInput from rows which were read without their signature_script. Only what was
    loaded or resolved is passed on, so the field stays unset and is left out of the response.
    """
    return [TxInput(**{k: v for k, v in vars(row).items() if k in TxInput.model_fields})
            for row in rows]

class TxOutput(BaseModel):
    id: int
    transaction_id: str
    index: int
    amount: int
    script_public_key: str
    script_public_key_address: str
    script_public_key_type: str
    accepting_block_hash: str | None

    class Config:
        from_attributes = True


class TxInput(BaseModel):
    id: int
    transaction_id: str
    index: int
    previous_outpoint_hash: str
    previous_outpoint_index: int
    previous_outpoint_resolved: TxOutput | None = None
    previous_outpoint_address: str | None = None
    previous_outpoint_amount: int | None = None
    signature_script: str | None = None
    sig_op_count: int | None = None

    class Config:
        from_attributes = True


# Every field has a default: with fields=... the routes return only the
# requested keys, and the routes' response_model_exclude_unset then leaves
# the others out instead of failing validation on them.
class TxModel(BaseModel):
    subnetwork_id: str | None = None
    transaction_id: str | None = None
    hash: str | None = None
    mass: str | None = None
    block_hash: List[str] | None = None
    block_time: int | None = None
    is_accepted: bool | None = None
    accepting_block_hash: str | None = None
    accepting_block_blue_score: int | None = None
    inputs: List[TxInput] | None = None
    outputs: List[TxOutput] | None = None

    class Config:
        from_attributes = True


class TxSearch(BaseModel):
    transactionIds: List[str]


class PreviousOutpointLookupMode(str, Enum):
    no = "no"
    light = "light"
    full = "full"


@app.get("/transactions/{transactionId}",
         response_model=TxModel,
         tags=["Hoosat transactions"],
         response_model_exclude_unset=True)
@sql_db_only
async def get_transaction(response: Response,
                          transactionId: str = Path(pattern="[a-f0-9]{64}"),
                          inputs: bool = True,
                          outputs: bool = True,
                          resolve_previous_outpoints: PreviousOutpointLookupMode =
                          Query(default=PreviousOutpointLookupMode.no,
                                description=DESC_RESOLVE_PARAM)):
    """
    Get block information for a given block id
    """
    async with async_session() as s:
        tx = await s.execute(select(Transaction, Block.blue_score) \
                             .join(Block, Transaction.accepting_block_hash == Block.hash, isouter=True)
                             .filter(Transaction.transaction_id == transactionId))

        tx = tx.first()

        tx_outputs = None
        tx_inputs = None

        if outputs:
            tx_outputs = await s.execute(select(TransactionOutput) \
                                         .filter(TransactionOutput.transaction_id == transactionId))

            tx_outputs = tx_outputs.scalars().all()
            tx_outputs = _unique_by_index(tx_outputs, prefer_key="script_public_key")

        if inputs:
            if resolve_previous_outpoints in ["light", "full"]:
                tx_inputs = await s.execute(select(TransactionInput, TransactionOutput)
                                            .outerjoin(TransactionOutput,
                                                       (TransactionOutput.transaction_id == TransactionInput.previous_outpoint_hash) &
                                                       (TransactionOutput.index == TransactionInput.previous_outpoint_index))
                                            .filter(TransactionInput.transaction_id == transactionId))

                tx_inputs = tx_inputs.all()

                if resolve_previous_outpoints in ["light", "full"]:
                    for tx_in, tx_prev_outputs in tx_inputs:
                        # it is possible, that the old tx is not in database. Leave fields empty
                        if not tx_prev_outputs:
                            tx_in.previous_outpoint_amount = None
                            tx_in.previous_outpoint_address = None
                            if resolve_previous_outpoints == "full":
                                tx_in.previous_outpoint_resolved = None
                            continue

                        tx_in.previous_outpoint_amount = tx_prev_outputs.amount
                        tx_in.previous_outpoint_address = tx_prev_outputs.script_public_key_address
                        if resolve_previous_outpoints == "full":
                            tx_in.previous_outpoint_resolved = tx_prev_outputs

                # remove unneeded list
                tx_inputs = [x[0] for x in tx_inputs]
                tx_inputs = _unique_by_index(tx_inputs, prefer_key="sig_op_count")
            else:
                tx_inputs = await s.execute(select(TransactionInput) \
                                            .filter(TransactionInput.transaction_id == transactionId))
                tx_inputs = tx_inputs.scalars().all()
                tx_inputs = _unique_by_index(tx_inputs, prefer_key="sig_op_count")

    if tx:
        return {
            "subnetwork_id": tx.Transaction.subnetwork_id,
            "transaction_id": tx.Transaction.transaction_id,
            "hash": tx.Transaction.hash,
            "mass": tx.Transaction.mass,
            "block_hash": tx.Transaction.block_hash,
            "block_time": tx.Transaction.block_time,
            "is_accepted": tx.Transaction.is_accepted,
            "accepting_block_hash": tx.Transaction.accepting_block_hash,
            "accepting_block_blue_score": tx.blue_score,
            "outputs": parse_obj_as(List[TxOutput], tx_outputs) if tx_outputs else None,
            "inputs": parse_obj_as(List[TxInput], tx_inputs) if tx_inputs else None
        }
    else:
        raise HTTPException(status_code=404, detail="Transaction not found", headers={
            "Cache-Control": "public, max-age=3"
        })


@app.post("/transactions/search",
          response_model=List[TxModel],
          tags=["Hoosat transactions"],
          response_model_exclude_unset=True)
@sql_db_only
async def search_for_transactions(txSearch: TxSearch,
                                  fields: str = "",
                                  resolve_previous_outpoints: PreviousOutpointLookupMode =
                                  Query(default=PreviousOutpointLookupMode.no,
                                        description=DESC_RESOLVE_PARAM),
                                  signature_scripts: bool = Query(default=True,
                                                                  description=DESC_SIGNATURE_SCRIPTS_PARAM)):
    """
    Get block information for a given block id
    """
    if len(txSearch.transactionIds) > 1000:
        raise HTTPException(422, "Too many transaction ids")

    if resolve_previous_outpoints in ["light", "full"] and len(txSearch.transactionIds) > 50:
        raise HTTPException(422, "Temporary issue: Transaction ids count is limited to 50 for light and full searches.")

    fields = fields.split(",") if fields else []

    async with async_session() as s:
        tx_list = await s.execute(select(Transaction, Block.blue_score)
                                  .join(Block, Transaction.accepting_block_hash == Block.hash, isouter=True)
                                  .filter(Transaction.transaction_id.in_(txSearch.transactionIds))
                                  .order_by(Transaction.block_time.desc()))

        tx_list = tx_list.all()

        if not fields or "inputs" in fields:
            # join TxOutputs if needed
            if resolve_previous_outpoints in ["light", "full"]:
                inputs_query = select(TransactionInput, TransactionOutput) \
                    .outerjoin(TransactionOutput,
                               (TransactionOutput.transaction_id == TransactionInput.previous_outpoint_hash) &
                               (TransactionOutput.index == TransactionInput.previous_outpoint_index)) \
                    .filter(TransactionInput.transaction_id.in_(txSearch.transactionIds))

            # without joining previous_tx_outputs
            else:
                inputs_query = select(TransactionInput) \
                    .filter(TransactionInput.transaction_id.in_(txSearch.transactionIds))

            if not signature_scripts:
                # do not even read them from the database
                inputs_query = inputs_query.options(defer(TransactionInput.signature_script))

            tx_inputs = (await s.execute(inputs_query)).all()

            if resolve_previous_outpoints in ["light", "full"]:
                for tx_in, tx_prev_outputs in tx_inputs:

                    # it is possible, that the old tx is not in database. Leave fields empty
                    if not tx_prev_outputs:
                        tx_in.previous_outpoint_amount = None
                        tx_in.previous_outpoint_address = None
                        if resolve_previous_outpoints == "full":
                            tx_in.previous_outpoint_resolved = None
                        continue

                    tx_in.previous_outpoint_amount = tx_prev_outputs.amount
                    tx_in.previous_outpoint_address = tx_prev_outputs.script_public_key_address
                    if resolve_previous_outpoints == "full":
                        tx_in.previous_outpoint_resolved = tx_prev_outputs

            # remove unneeded list
            tx_inputs = [x[0] for x in tx_inputs]
            tx_inputs = _unique_by_index(tx_inputs, prefer_key="sig_op_count")
        else:
            tx_inputs = None

        if not fields or "outputs" in fields:
            tx_outputs = await s.execute(select(TransactionOutput) \
                                         .filter(TransactionOutput.transaction_id.in_(txSearch.transactionIds)))
            tx_outputs = tx_outputs.scalars().all()
            tx_outputs = _unique_by_index(tx_outputs, prefer_key="script_public_key")
        else:
            tx_outputs = None

    parse_inputs = (lambda rows: parse_obj_as(List[TxInput], rows)) if signature_scripts \
        else _inputs_without_signature_script

    return (filter_fields({
        "subnetwork_id": tx.Transaction.subnetwork_id,
        "transaction_id": tx.Transaction.transaction_id,
        "hash": tx.Transaction.hash,
        "mass": tx.Transaction.mass,
        "block_hash": tx.Transaction.block_hash,
        "block_time": tx.Transaction.block_time,
        "is_accepted": tx.Transaction.is_accepted,
        "accepting_block_hash": tx.Transaction.accepting_block_hash,
        "accepting_block_blue_score": tx.blue_score,
        "outputs": parse_obj_as(List[TxOutput],
                                [x for x in tx_outputs if x.transaction_id == tx.Transaction.transaction_id])
        if tx_outputs else None,  # parse only if needed
        "inputs": parse_inputs([x for x in tx_inputs if x.transaction_id == tx.Transaction.transaction_id])
        if tx_inputs else None  # parse only if needed
    }, fields) for tx in tx_list)
