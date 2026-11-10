"""Fix one input's resolved configuration selection in its admission batch."""

from ..core.model.selection import skill_sources
from ..definitions.configuration import resolve_selection, stored_limit
from ..util.time import deadline_after
from ..core.model.skill_text import authorize_skill_read


def stamp(session, record) -> None:
    """Copy the current filled values onto an input that is about to commit.

    Host defaults over the explicit layer, including an empty layer. The
    copy is not a pointer at that layer: a later configure, clear or rebind
    does not change this record. A selected ``timeoutMs`` replaces the
    deadline this staging pass already computed from the channel ceiling.
    """
    _options, defaults = session._configuration_surface()
    record["selection"] = resolve_selection(
        defaults, session._explicit_layer())
    authorize_skill_read(session, skill_sources(record))
    timeout = stored_limit(record["selection"], "timeoutMs")
    if type(timeout) is int and "deadlineAt" in record:
        record["deadlineAt"] = deadline_after(timeout)
