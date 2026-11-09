"""Invocation-bound execution ports over Session-owned conversation carriers."""


def consume_task(task) -> None:
    """Observe a host/child task even after its original waiter left."""
    if not task.cancelled():
        task.exception()


class ConversationRun:
    """Capture one immutable qualification without copying durable state.

    Both investigations and their children use this run view. The persistent
    carrier keeps conversation/message projections and survives recovery;
    this view and its captured invocation exist only for the current drive.
    """

    def __init__(self, carrier, qualify):
        self._carrier = carrier
        self.qualify = qualify
        self.session = carrier.session
        self.configuration = carrier.configuration
        self.entry = carrier.entry
        self.provider = carrier.provider
        self.tools = carrier.tools
        self.turn_id = carrier.turn_id
        self.generation = carrier.generation
        self._messages = carrier._messages
        self.end_parameters = carrier.end_parameters
        self.end_validate = carrier.end_validate
        self.journal = carrier.journal
        self.protocol = carrier.protocol
        self.channel = carrier.channel
        self.session_id = carrier.session_id
        self.principal = carrier.principal
        self._calls = carrier._calls
        self.apply_batch = carrier.apply_batch
        self.track_tool = carrier.track_tool

    @property
    def conversation(self):
        return self._carrier.conversation

    def append(self, batch):
        self.qualify()
        return self._carrier.append(batch)

    def check(self, action):
        try:
            self._carrier.check(action)
        finally:
            self.qualify()

    def authorize(self, access):
        try:
            return self._carrier.authorize(access)
        finally:
            self.qualify()

    def resolve_credential(self, principal, reference):
        try:
            return self._carrier.resolve_credential(principal, reference)
        finally:
            self.qualify()

    def record_attempt(self, request_id, reference, attempt):
        self.qualify()
        return self._carrier.record_attempt(request_id, reference, attempt)

    def observe_attempt(self, request_id, reference, number):
        self.qualify()
        return self._carrier.observe_attempt(request_id, reference, number)

    def _history_context(self):
        try:
            return self._carrier._history_context()
        finally:
            self.qualify()

    def history(self):
        return self._history_context().messages
