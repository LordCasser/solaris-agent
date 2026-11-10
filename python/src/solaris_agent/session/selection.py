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

    Nothing filled means no ``selection`` field at all: a channel that
    declares no configuration resolves to an empty object, and writing it
    would change the log shape of every such record. Dispatch reads a
    missing selection as the channel binding, which is what that empty
    object resolves to.
    """
    _options, defaults = session._configuration_surface()
    selection = resolve_selection(defaults, session._explicit_layer())
    if selection:
        record["selection"] = selection
    authorize_skill_read(session, skill_sources(record))
    timeout = stored_limit(selection, "timeoutMs")
    if type(timeout) is int and "deadlineAt" in record:
        record["deadlineAt"] = deadline_after(timeout)
