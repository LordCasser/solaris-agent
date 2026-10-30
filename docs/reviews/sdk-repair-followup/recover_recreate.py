import asyncio, tempfile
from pathlib import Path
from uuid import UUID
from solaris_agent import create_agent_server, define_generation_channel

PROVIDER = {'id':'model','type':'chat-completions','baseUrl':'https://example.invalid/v1','auth':{'scheme':'bearer','credentialRef':'key'},'models':[{'id':'text','contextTokens':8192,'maxOutputTokens':1024}]}
HASH = 'd' * 64
OWNER_A = {'namespace':'recover-audit','id':'A','scope':'team'}
OWNER_B = {'namespace':'recover-audit','id':'B','scope':'team'}
CHANNEL = define_generation_channel(name='generate',version='1',generate={'model':'model/text','instructions':'Answer','sampling':{'maxOutputTokens':128}},parse_input=lambda x:x,render_input=lambda x:x['prompt'],read_output=lambda text,_:text)

class Protocol:
    def __init__(self):
        self.calls = 0
        self.first_started = asyncio.Event()
        self.release_first = asyncio.Event()
        self.second_started = asyncio.Event()
    async def stream(self,_request):
        self.calls += 1
        if self.calls == 1:
            self.first_started.set()
            await self.release_first.wait()
        else:
            self.second_started.set()
        yield {'type':'result','text':'new B resumed by stale recover','stop':'stop'}

async def main():
    with tempfile.TemporaryDirectory(prefix='solaris-recover-auth-gate-') as directory:
        scan_a_waiting, release_a = asyncio.Event(), asyncio.Event()
        armed = False
        async def authorize(access):
            if armed and access['action'] == 'execute' and access['owner']['id'] == 'A':
                scan_a_waiting.set()
                await release_a.wait()
            return True
        protocol = Protocol()
        core = await create_agent_server(data_dir=Path(directory),channels=[CHANNEL],providers=[PROVIDER],implementation_hashes={'generate':HASH},authorize=authorize,resolve_credential=lambda *_:'secret',protocol=protocol)
        sid_a, sid_b = str(UUID(int=1)), str(UUID(int=2))
        try:
            await core.create_session(channel='generate',session_id=sid_a,principal=OWNER_A)
            old_b = await core.create_session(channel='generate',session_id=sid_b,principal=OWNER_B)
            armed = True
            recovery = asyncio.create_task(core.recover())
            await asyncio.wait_for(scan_a_waiting.wait(),3)
            await core.delete_session(channel='generate',session_id=sid_b,principal=OWNER_B)
            fresh_b = await core.create_session(channel='generate',session_id=sid_b,principal=OWNER_B)
            await fresh_b.submit(request_id='fresh-work',content={'prompt':'new B work'})
            await asyncio.wait_for(protocol.first_started.wait(),3)
            await fresh_b.close()  # Persisted input remains nonterminal for explicit resume.
            journal_path = fresh_b._stored.journal.path
            frozen_bytes = journal_path.read_bytes()
            release_a.set()
            await asyncio.wait_for(recovery,3)
            assert protocol.calls == 1, "stale recover dispatched the replacement session"
            assert journal_path.read_bytes() == frozen_bytes, "stale recover changed the replacement journal"
            assert not fresh_b._stored.input('fresh-work').get('terminal')
            await fresh_b.resume()
            await asyncio.wait_for(protocol.second_started.wait(),3)
            result = await asyncio.wait_for(fresh_b.submission('fresh-work').wait(),3)
            assert protocol.calls == 2
            assert result['status'] == 'completed'
            assert old_b._stored is not fresh_b._stored
            print('stale recovery skipped the replacement; explicit resume completed its input')
        finally:
            release_a.set()
            protocol.release_first.set()
            await core.close()

asyncio.run(main())
