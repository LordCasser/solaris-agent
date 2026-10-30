import asyncio, json, tempfile
from pathlib import Path
from uuid import uuid4
from solaris_agent import create_agent_server, define_interactive_channel, define_tool

OWNER={'namespace':'tool-capacity-audit','id':'owner','scope':'team'}
PROVIDER={'id':'model','type':'chat-completions','baseUrl':'https://example.invalid/v1','auth':{'scheme':'bearer','credentialRef':'key'},'models':[{'id':'text','contextTokens':3_000_000,'maxOutputTokens':1_000_000}]}
HASH='e'*64
ROLE={'model':'model/text','instructions':'Use lookup.','sampling':{'maxOutputTokens':1_000_000},'tools':['lookup']}

class Protocol:
    def __init__(self,arg_size):
        self.arg_size=arg_size
        self.calls=0
    async def stream(self,_request):
        self.calls+=1
        if self.calls==1:
            argument_json=json.dumps({'blob':'x'*self.arg_size},separators=(',',':'))
            yield {'type':'result','text':'','stop':'tools','toolCalls':[{'id':'big-call','name':'lookup','arguments':argument_json}]}
        else:
            yield {'type':'result','text':'done','stop':'stop'}

async def run_case(root,arg_size):
    executions=[]
    tool=define_tool(name='lookup',description='Lookup',parameters={'type':'object','properties':{'blob':{'type':'string'}},'required':['blob'],'additionalProperties':False},execute=lambda args,_ctx:(executions.append(len(args['blob'])) or {'data':'ok'}))
    channel=define_interactive_channel(name='chat',version='1',tools=['lookup'],conversation=ROLE,limits={'timeoutMs':30000,'requestTimeoutMs':30000})
    protocol=Protocol(arg_size)
    core=await create_agent_server(data_dir=root,channels=[channel],providers=[PROVIDER],implementation_hashes={'chat':HASH},authorize=lambda _:True,resolve_credential=lambda *_:'secret',protocol=protocol,registered_tools=[tool],max_model_output_bytes=1024*1024)
    try:
        session=await core.create_session(channel='chat',session_id=str(uuid4()),principal=OWNER)
        receipt=await session.submit(branch_id=(await session.view())['branch']['branchId'],request_id='case',content='q'*48000)
        result=await asyncio.wait_for(receipt.wait(),10)
        print({'argument_bytes':arg_size,'public_outcome':result,'model_calls':protocol.calls,'tool_executions':len(executions),'tool_execution_lengths':executions,'attempts':[(v.get('outcome'),v.get('code'),v.get('retryable')) for k,v in session._stored.records.items() if k.startswith('attempt:')]})
    finally:
        await core.close()

async def main():
    with tempfile.TemporaryDirectory(prefix='solaris-large-tool-capacity-') as directory:
        for size in [200000,490000,520000]:
            await run_case(Path(directory)/str(size),size)

if __name__ == '__main__':
    asyncio.run(main())
