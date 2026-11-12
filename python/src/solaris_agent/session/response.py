"""Deliver one adopted response from a fixed physical journal snapshot."""

from ..core.surface import response_view
from ..errors import ServiceError
from . import request_material, usage
from .fact_read import MaterialRead
from ..core.model.skill_text import authorize_saved_skills


def read(session, request_ref) -> dict:
    if not isinstance(request_ref, str) or not request_ref:
        raise ServiceError("response-not-found", 404)
    usage._metadata_open(session)
    commit_seq = session._journal.seq
    records = session._journal.snapshot(until_seq=commit_seq)
    owner = usage._metadata_owner(records)
    usage._authorize_metadata_read(session, owner)
    result = response_view(records, commit_seq, request_ref)
    material = MaterialRead(session, owner, records)
    request = records.get("request:" + request_ref)
    authorize_saved_skills(session, request)
    material.authorize_model(result["model"])
    producers = request_material.producers(
        session, records, commit_seq, request_ref, material)
    material.authorize(producers)
    usage._authorize_metadata_read(session, owner)
    material.authorize_model(result["model"])
    material.authorize(producers)
    usage._metadata_open(session)
    usage._belongs(session, owner)
    return result
